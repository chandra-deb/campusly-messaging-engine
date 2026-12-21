"""Messaging integration checks against the disposable Compose project in verify.sh."""
from base64 import urlsafe_b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
from select import select
import socket
import subprocess
import sys
import threading
from time import monotonic, sleep
import unittest
import uuid
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from smoke import BASE, client, ready
from messaging import (
    Client, CursorExpiredError, DurableConsumer, LeaseLostError, LiveSubscription,
    MessagingError, NotQuarantinedError, RoomSyncer, WebSocketClosed,
    WebSocketConnection, WebSocketError, dedupe_deliveries,
)


def disposable_compose():
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    sentinel = os.environ.get("MESSAGING_VERIFY_SENTINEL_FILE")
    token = os.environ.get("MESSAGING_VERIFY_SENTINEL_TOKEN")
    if not re.fullmatch(r"msg-f0-[0-9a-f]{16}", project) or not sentinel or not token:
        raise RuntimeError("integration faults require the disposable verifier sentinel and project")
    try:
        path = Path(sentinel)
        if not path.is_file() or path.read_text().strip() != f"{project}:{token}":
            raise RuntimeError("disposable verifier sentinel did not match the project")
    except (OSError, ValueError) as error:
        raise RuntimeError("could not read the disposable verifier sentinel") from error

    compose = ["docker", "compose", "--env-file", ".local/dev.env", "-p", project]
    try:
        containers = subprocess.check_output(
            compose + ["ps", "--status", "running", "--quiet", "db"], text=True, timeout=10,
        ).split()
        if len(containers) != 1:
            raise RuntimeError("disposable verifier requires one running db container")
        status = subprocess.check_output(
            ["docker", "inspect", "--type", "container", "--format",
             '{{.State.Running}} {{index .Config.Labels "com.docker.compose.project"}}', containers[0]],
            text=True, timeout=10,
        ).strip()
        if status != f"true {project}":
            raise RuntimeError("running db container does not belong to the disposable verifier project")
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        raise RuntimeError("could not verify the disposable db container") from error
    return compose


COMPOSE = disposable_compose()


def psql_cmd(database="messaging"):
    return COMPOSE + ["exec", "-T", "db", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                      "-U", "postgres", "-d", database]


PSQL = psql_cmd("messaging")
ADVISORY_GATE = "19480, 1"
SNAPSHOT_CLAIM = "19480, 2"
CONVERSATION_LOCK_WAIT = ("wait_event IN ('transactionid','tuple') "
                          "AND query LIKE 'SELECT % FROM conversations % FOR UPDATE'")
MIGRATION_FILES = (
    "001_foundation.sql", "002_group_manager_lookup.sql", "003_invitations_discovery_provisioning.sql",
    "004_outbox_worker_lease.sql", "005_engine_readiness.sql", "006_durable_consumers.sql",
)
PUBLIC_TABLES = (
    "app_event_streams", "consumer_deliveries", "consumer_subscriptions", "conversations",
    "durable_event_targets", "durable_events", "invitations", "members", "messages", "outbox",
    "retired_provision_keys", "schema_versions",
)
# Tables that hold rows belonging to one conversation. durable_events is
# deliberately absent: it has no foreign key to conversations and survives
# DeleteGroup so conversation.deleted.v1 can be delivered.
ROOM_TABLES = ("conversations", "members", "invitations", "messages", "outbox")
TIMESTAMP_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$"
OUTBOX_METRICS = (
    "messaging_outbox_backlog", "messaging_outbox_oldest_unpublished_age_seconds",
    "messaging_outbox_active_leases", "messaging_outbox_claims_total",
    "messaging_outbox_publish_attempts_total", "messaging_outbox_publish_success_total",
    "messaging_outbox_publish_errors_total", "messaging_outbox_zero_subscriber_publishes_total",
    "messaging_outbox_published_total", "messaging_outbox_retries_scheduled_total",
    "messaging_outbox_lease_recoveries_total", "messaging_outbox_mark_conflicts_total",
    "messaging_outbox_claim_errors_total", "messaging_outbox_mark_errors_total",
    "messaging_outbox_retry_errors_total", "messaging_outbox_storage_errors_total",
    "messaging_outbox_invalid_events_total",
)
EDGE_LATENCY_BUCKETS = (
    "0.0005", "0.001", "0.002", "0.005", "0.01", "0.02", "0.05",
    "0.1", "0.25", "0.5", "1", "2.5", "5", "+Inf",
)
EDGE_DB_POOL_METRICS = (
    "messaging_db_pool_max_open_connections",
    "messaging_db_pool_open_connections",
    "messaging_db_pool_in_use_connections",
    "messaging_db_pool_idle_connections",
    "messaging_db_pool_wait_total",
    "messaging_db_pool_wait_seconds_total",
    "messaging_db_pool_max_idle_closed_total",
    "messaging_db_pool_max_idle_time_closed_total",
    "messaging_db_pool_max_lifetime_closed_total",
)
EDGE_METRICS = (
    "messaging_ws_connections_active",
    "messaging_ws_connections_pending",
    "messaging_ws_subscriptions_active",
    "messaging_ws_subscriptions_opened_total",
    "messaging_ws_admissions_total",
    "messaging_ws_admission_failures_total",
    "messaging_ws_broker_frames_received_total",
    "messaging_ws_hints_enqueued_total",
    "messaging_ws_hints_duplicates_total",
    "messaging_ws_hints_sent_total",
    "messaging_ws_slow_consumer_closes_total",
    "messaging_ws_revocation_closes_total",
    "messaging_ws_revalidations_total",
    "messaging_ws_revalidation_errors_total",
    "messaging_ws_subscribe_errors_total",
    "messaging_ws_drain_seconds",
    *(f'messaging_ws_hint_write_duration_seconds_bucket{{le="{le}"}}' for le in EDGE_LATENCY_BUCKETS),
    "messaging_ws_hint_write_duration_seconds_sum",
    "messaging_ws_hint_write_duration_seconds_count",
    *(
        series
        for kind in ("hint", "idle")
        for series in (
            *(
                f'messaging_ws_revalidation_duration_seconds_bucket{{kind="{kind}",le="{le}"}}'
                for le in EDGE_LATENCY_BUCKETS
            ),
            f'messaging_ws_revalidation_duration_seconds_sum{{kind="{kind}"}}',
            f'messaging_ws_revalidation_duration_seconds_count{{kind="{kind}"}}',
        )
    ),
    *(f'{name}{{role="edge"}}' for name in EDGE_DB_POOL_METRICS),
)
HINT_FIELDS = frozenset({
    "schema_version", "event_id", "event_type", "app", "conversation_id", "seq", "created_at",
})
MIGRATION_DIR = ROOT / "migrations"


def sql(query, timeout=10, database="messaging"):
    return subprocess.check_output(psql_cmd(database), input=query, text=True, timeout=timeout).strip()


def sql_timestamp(column):
    """Render a timestamptz exactly as the API does."""
    return f"""to_char({column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')"""


def legacy_send_hash(message_id, body):
    """send_hash of a pre-v5 message, framed as Go's ComputeSendHash frames it."""
    frame = b"".join((
        b"messaging/send/v1\x00", uuid.UUID(message_id).bytes, len(body).to_bytes(4, "big"), body,
        b"\x00", bytes(8),  # no reply_to_seq
        bytes(4),           # no mentions
        b"\x00", bytes(4),  # no metadata
    ))
    return hashlib.sha256(frame).hexdigest()


def dev_env(name):
    env_path = ROOT / ".local" / "dev.env"
    for line in env_path.read_text(encoding="utf-8").splitlines():
        key, sep, value = line.partition("=")
        if sep and key.strip() == name:
            return value.strip()
    raise RuntimeError(f"{name} not found in .local/dev.env")


def messaging_password():
    return dev_env("MESSAGING_PASSWORD")


def redis_password():
    return dev_env("REDIS_PASSWORD")


def redis_test_password():
    return dev_env("REDIS_TEST_PASSWORD")


def edge_redis_password():
    return dev_env("REDIS_EDGE_PASSWORD")


def scratch_database_url(database):
    return f"postgres://messaging:{quote(messaging_password(), safe='')}@db:5432/{database}?sslmode=disable"


def parse_json_logs(text):
    entries = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict):
            entries.append(entry)
    return entries


def wait_http(base, path, expected, timeout=25):
    deadline = monotonic() + timeout
    while True:
        try:
            with urlopen(base + path, timeout=2) as response:
                if response.status == expected:
                    return
        except HTTPError as error:
            with error:
                if error.code == expected:
                    return
        except OSError:
            pass
        if monotonic() >= deadline:
            raise RuntimeError(f"{path} did not return {expected} from {base}")
        sleep(.05)


def parse_metrics(worker_base):
    request = Request(worker_base + "/metrics", method="GET")
    try:
        with urlopen(request, timeout=5) as response:
            status, headers, body = response.status, dict(response.headers), response.read().decode("utf-8")
    except HTTPError as error:
        with error:
            status, headers, body = error.code, dict(error.headers), error.read().decode("utf-8")
    metrics = {}
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        name, _, value = line.partition(" ")
        try:
            metrics[name] = float(value.split()[0])
        except (IndexError, ValueError):
            continue
    return status, headers, metrics


class MessagingTests(unittest.TestCase):
    base = BASE

    def signed_client(self, kind, subject, scopes):
        signed = client(kind, subject, scopes)
        signed.base = self.base
        return signed

    def denied(self, status, fn, *args, code=None, **kwargs):
        with self.assertRaises(MessagingError) as error:
            fn(*args, **kwargs)
        self.assertEqual(status, error.exception.status)
        if code is not None:
            self.assertEqual(code, error.exception.code)

    @staticmethod
    def http_response(actor, method, path, body=None):
        headers = {"Authorization": "Bearer " + actor.token(), "Content-Type": "application/json"}
        req = Request(actor.base + path, body, headers, method=method)
        try:
            response = actor.http.open(req, timeout=10)
        except HTTPError as error:
            response = error
        with response:
            return response.status, None if response.status == 204 else json.load(response)

    @contextmanager
    def disposable_api(self, database="messaging", app="demo", extra_env=None):
        name = f"{os.environ['COMPOSE_PROJECT_NAME']}-api-{uuid.uuid4().hex[:12]}"
        extra_env = dict(extra_env or {})
        env = {**os.environ, "DATABASE_URL": scratch_database_url(database), "APP_ID": app, **extra_env}
        command = COMPOSE + ["run", "-d", "--rm", "--no-deps", "--name", name]
        for key in ("DATABASE_URL", "APP_ID", *extra_env):
            command.extend(["-e", key])
        command.extend(["-p", "127.0.0.1::8090", "api"])
        try:
            subprocess.run(command, env=env, check=True, capture_output=True, text=True, timeout=30)
            mapping = subprocess.check_output(
                ["docker", "port", name, "8090/tcp"], text=True, timeout=10,
            ).strip()
            base = "http://127.0.0.1:" + mapping.rsplit(":", 1)[1]
            ready(base)
            yield base
        finally:
            subprocess.run(["docker", "rm", "-f", name], check=False, capture_output=True, timeout=15)

    @contextmanager
    def disposable_worker(self, app, database="messaging", redis_url=None, extra_env=None,
                          wait_ready=True, auto_remove=True):
        name = f"{os.environ['COMPOSE_PROJECT_NAME']}-worker-{uuid.uuid4().hex[:12]}"
        extra_env = dict(extra_env or {})
        env = {
            **os.environ,
            "DATABASE_URL": scratch_database_url(database),
            "APP_ID": app,
            "REDIS_URL": redis_url or f"redis://testsub:{redis_test_password()}@redis:6379/0",
            **extra_env,
        }
        command = COMPOSE + ["run", "-d"]
        if auto_remove:
            command.append("--rm")
        command.extend(["--no-deps", "--name", name])
        for key in ("DATABASE_URL", "APP_ID", "REDIS_URL", *extra_env):
            command.extend(["-e", key])
        command.extend(["-p", "127.0.0.1::8091", "worker"])
        try:
            subprocess.run(command, env=env, check=True, capture_output=True, text=True, timeout=30)
            mapping = subprocess.check_output(
                ["docker", "port", name, "8091/tcp"], text=True, timeout=10,
            ).strip()
            base = "http://127.0.0.1:" + mapping.rsplit(":", 1)[1]
            wait_http(base, "/readyz" if wait_ready else "/healthz", 200, timeout=30)
            yield name, base
        finally:
            subprocess.run(["docker", "rm", "-f", name], check=False, capture_output=True, timeout=15)

    @contextmanager
    def redis_subscriber(self, *channels):
        self.assertTrue(channels)
        env = {**os.environ, "REDISCLI_AUTH": redis_test_password()}
        process = subprocess.Popen(
            COMPOSE + [
                "exec", "-T", "-e", "REDISCLI_AUTH", "redis", "sh", "-c",
                'echo $$; exec redis-cli --user testsub -h 127.0.0.1 --raw SUBSCRIBE "$@"',
                "_", *channels,
            ],
            env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        buffer = bytearray()
        sub_pid = None

        def read_line(timeout):
            deadline = monotonic() + timeout
            while b"\n" not in buffer:
                remaining = deadline - monotonic()
                if remaining <= 0 or not select([process.stdout], [], [], remaining)[0]:
                    self.fail(f"timed out after {timeout}s waiting for Redis subscription output")
                chunk = os.read(process.stdout.fileno(), 4096)
                if not chunk:
                    self.fail(f"Redis subscriber exited early: {process.stderr.read().decode('utf-8', 'replace')}")
                buffer.extend(chunk)
            line, _, _ = buffer.partition(b"\n")
            del buffer[:len(line) + 1]
            return line.rstrip(b"\r").decode("utf-8")

        try:
            pid_line = read_line(10).strip()
            self.assertTrue(pid_line.isdigit(), f"unexpected Redis subscriber pid line: {pid_line!r}")
            sub_pid = pid_line
            acknowledged = set()
            while len(acknowledged) < len(channels):
                frame = (read_line(10), read_line(10), read_line(10))
                self.assertEqual(frame[0], "subscribe", f"unexpected Redis ack frame: {frame}")
                self.assertIn(frame[1], channels, f"unexpected Redis subscription channel: {frame[1]}")
                acknowledged.add(frame[1])
            self.assertEqual(len(acknowledged), len(channels))

            def next_hint(timeout=5):
                deadline = monotonic() + timeout
                frame = []
                for _ in range(3):
                    frame.append(read_line(max(0.0, deadline - monotonic())))
                self.assertEqual(frame[0], "message", f"unexpected Redis message frame: {frame[:1]}")
                self.assertIn(frame[1], channels, f"unexpected Redis message channel: {frame[1]}")
                next_hint.last_raw = frame[2]
                return frame[1], json.loads(frame[2])

            next_hint.last_raw = None
            yield next_hint
        finally:
            if sub_pid:
                subprocess.run(
                    COMPOSE + ["exec", "-T", "redis", "kill", sub_pid],
                    check=False, capture_output=True, text=True, timeout=10,
                )
            if process.poll() is None:
                process.terminate()
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()

    @staticmethod
    def http_status_headers(base, path):
        try:
            with urlopen(base + path, timeout=5) as response:
                return response.status, dict(response.headers)
        except HTTPError as error:
            with error:
                return error.code, dict(error.headers)

    @staticmethod
    def http_json(base, path):
        try:
            with urlopen(base + path, timeout=5) as response:
                return response.status, json.load(response)
        except HTTPError as error:
            with error:
                return error.code, json.load(error)

    @staticmethod
    def redis_cli(*arguments, auth=None, user=None, timeout=10):
        env = dict(os.environ)
        command = COMPOSE + ["exec", "-T"]
        if auth is not None:
            env["REDISCLI_AUTH"] = auth
            command.extend(["-e", "REDISCLI_AUTH"])
        command.extend(["redis", "redis-cli", "-h", "127.0.0.1", "--raw"])
        if user:
            command.extend(["--user", user])
        command.extend(arguments)
        return subprocess.run(command, env=env, capture_output=True, text=True, timeout=timeout)

    @staticmethod
    def app_client(base, app, kind, subject, scopes):
        token = subprocess.check_output(
            [ROOT / ".local/devissuer", "token", "-app", app, ROOT / ".local/issuer",
             kind, subject, scopes], text=True,
        ).strip()
        return Client(base, lambda: token)


class Foundation(MessagingTests):

    def setUp(self):
        self.provisioner = self.signed_client("service", "adapter", "provision")
        self.alice = self.signed_client("human", "a", "join send history provision")
        self.agent = self.signed_client("agent", "a", "join send history")
        self.outsider = self.signed_client("human", "other", "join send history")
        self.members = [dict(kind="human", sub="a"), dict(kind="agent", sub="a")]
        self.room = self.provisioner.provision("group", self.members)

    def test_identity_and_membership(self):
        self.denied(403, self.alice.provision, "group", self.members)
        agent_with_provision = self.signed_client("agent", "a", "provision join send history")
        self.denied(403, agent_with_provision.provision, "group", self.members)
        self.denied(403, self.provisioner.history, self.room)
        for room in (self.room, str(uuid.uuid4())):
            self.denied(404, self.outsider.history, room)
            self.denied(404, self.outsider.send, room, "x", "text")
            self.denied(404, self.outsider.join, room)
        self.denied(400, self.alice.request, "POST", self.alice.path(self.room) + "/messages",
                    {"client_key": "x", "text": "body", "sender": "agent:a"})
        self.denied(400, self.alice.history, self.room, -1)
        self.denied(400, self.alice.history, self.room, 0, 101)
        self.denied(404, self.agent.history, self.provisioner.provision("group", self.members[:1]))
        self.assertEqual(self.alice.history(self.room), [])

    def test_direct_pairs(self):
        for kinds in (("human", "human"), ("human", "agent"), ("agent", "agent")):
            refs = [dict(kind=k, sub=s) for k, s in zip(kinds, ["first", "second"])]
            room = self.provisioner.provision("direct", refs)
            self.assertEqual(room, self.provisioner.provision("direct", refs[::-1]))
            m = self.signed_client(kinds[0], "first", "send").send(room, "k", "hi")
            self.assertEqual([m], self.signed_client(kinds[1], "second", "history").history(room))
            self.denied(404, self.outsider.join, room)
        self.denied(400, self.provisioner.provision, "direct", self.members[:1])
        self.denied(400, self.provisioner.provision, "direct", [self.members[0]] * 2)
        self.denied(400, self.provisioner.provision, "direct", self.members, "public")

    def test_concurrent_direct_provision(self):
        def provision(i):
            members = self.members if i % 2 == 0 else self.members[::-1]
            return self.provisioner.provision("direct", members)

        with ThreadPoolExecutor(max_workers=8) as pool:
            rooms = list(pool.map(provision, range(8)))
        self.assertEqual(rooms, [str(uuid.UUID(rooms[0]))] * 8)
        message = self.alice.send(rooms[0], "same-subject", "distinct principal kinds")
        self.assertEqual(message["sender"], "human:a")
        self.assertEqual(self.agent.history(rooms[0]), [message])

    def test_open_admission(self):
        for visibility in ("public", "private"):
            room = self.provisioner.provision("group", self.members, visibility, "open")
            message = self.alice.send(room, "pre-join", "sent before joining")
            self.denied(404, self.outsider.history, room)
            self.outsider.join(room)
            self.outsider.join(room)
            self.assertEqual([message], self.outsider.history(room))

    def test_service_member_and_public_managed_admission(self):
        service = self.signed_client("service", "worker", "send history")
        members = self.members + [dict(kind="service", sub="worker")]
        room = self.provisioner.provision("group", members, "public", "managed")
        self.denied(404, self.outsider.join, room)
        message = service.send(room, "service-message", "from a service member")
        self.assertEqual("service:worker", message["sender"])
        self.assertEqual([message], service.history(room))

    def test_atomic_send_and_cursor(self):
        def send(key):
            return self.alice.send(self.room, key, "text")
        with ThreadPoolExecutor(max_workers=8) as pool:
            copies = list(pool.map(send, ["retry"] * 16))
            messages = list(pool.map(send, map(str, range(16))))
        self.assertTrue(all(m == copies[0] for m in copies))
        self.assertEqual(sorted(m["seq"] for m in messages), list(range(2,18)))
        self.denied(409, self.alice.send, self.room, "retry", "different")
        m = self.agent.send(self.room, "retry", "other sender")
        self.assertEqual(m["seq"], 18)
        self.assertEqual([m["seq"] for m in self.agent.history(self.room, 4, 3)], [5,6,7])
        self.assertEqual(self.agent.history(self.room, 18), [])
        self.assertEqual(sql(f"SELECT count(*) FROM outbox WHERE conversation='{uuid.UUID(self.room)}'"), "18")

    def test_send_blocked_by_concurrent_member_removal(self):
        room = uuid.UUID(self.room)
        with ThreadPoolExecutor(max_workers=1) as pool, subprocess.Popen(
            PSQL, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        ) as removal:
            removal.stdin.write(f"""BEGIN;
                SET LOCAL statement_timeout = '4s';
                SET LOCAL idle_in_transaction_session_timeout = '12s';
                DO $$ BEGIN
                    PERFORM id FROM conversations WHERE app='demo' AND id='{room}' FOR UPDATE;
                    DELETE FROM members WHERE app='demo' AND conversation='{room}' AND principal='human:a';
                END $$;
                SELECT 'LOCKED:' || pg_backend_pid();
            """)
            removal.stdin.flush()
            self.assertTrue(select([removal.stdout], [], [], 8)[0], "member removal did not acquire the lock")
            marker = removal.stdout.readline().strip()
            self.assertRegex(marker, r"^LOCKED:[0-9]+$")
            blocker = int(marker.partition(":")[2])

            send = pool.submit(self.alice.send, self.room, "race-key", "must-not-commit")
            deadline = monotonic() + 3
            while True:
                waiting = sql(f"SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() "
                              f"AND usename='messaging' AND {blocker}=ANY(pg_blocking_pids(pid)))", timeout=2)
                if waiting == "t":
                    break
                self.assertFalse(send.done(), "send finished before waiting on the removal transaction")
                self.assertLess(monotonic(), deadline, "send did not wait on the removal transaction")
                sleep(.05)

            removal.communicate("COMMIT;\n", timeout=5)
            self.assertEqual(removal.returncode, 0)
            with self.assertRaises(MessagingError) as rejected:
                send.result(timeout=5)
            self.assertEqual((rejected.exception.status, rejected.exception.code), (404, "unavailable"))

        for table in ("messages", "outbox"):
            self.assertEqual(sql(f"SELECT count(*) FROM {table} WHERE app='demo' AND conversation='{room}'"), "0")

    def test_app_partition_and_http_boundary(self):
        # A different application's member with the same subject and room ID
        # must not authorize a read or write in the current application.
        room = uuid.UUID(self.room)
        sql(f"""INSERT INTO conversations(app,id,kind,visibility,admission)
             VALUES ('other','{room}','group','private','managed');
             INSERT INTO members(app,conversation,principal)
             VALUES ('other','{room}','human:other');""")
        self.denied(404, self.outsider.history, self.room)
        self.denied(404, self.outsider.send, self.room, "app", "no")
        for path in ("/healthz", "/readyz", "/metrics"):
            with urlopen(self.base + path, timeout=2) as response:
                self.assertEqual(response.status, 200)
                if path == "/metrics":
                    self.assertIn(b"messaging_requests_total", response.read())
        prefix, _, signature = self.alice.token().rpartition(".")
        signature = ("A" if signature[0] != "A" else "B") + signature[1:]
        for headers in ({}, {"Authorization": f"Bearer {prefix}.{signature}"}):
            with self.assertRaises(HTTPError) as rejected:
                urlopen(Request(self.base + "/v1/conversations", data=b"{}", headers=headers), timeout=2)
            with rejected.exception as response:
                self.assertEqual(response.code, 401)

    def test_payload_bounds(self):
        path = self.alice.path(self.room) + "/messages"
        self.denied(400, self.alice.request, "POST", path, {"client_key": "oversize", "text": "a" * 65536})
        for text in ("", " \t\n", "a\x00b", "x" * 8193, "é" * 4097):
            self.denied(400, self.alice.send, self.room, "invalid-text", text)
        self.assertEqual(self.alice.history(self.room), [])

    def test_concurrent_migrators(self):
        command = COMPOSE + ["run", "--rm", "--no-deps", "-T", "migrate"]
        with ThreadPoolExecutor(max_workers=2) as pool:
            runs = [pool.submit(subprocess.run, command, check=True, timeout=45) for _ in range(2)]
            for run in runs:
                self.assertEqual(run.result().returncode, 0)

    def test_fresh_concurrent_migrators(self):
        scratch_db = f"scratch_{uuid.uuid4().hex[:12]}"
        sql(f"CREATE DATABASE {scratch_db} OWNER messaging;", database="postgres")
        try:
            env = {**os.environ, "DATABASE_URL": scratch_database_url(scratch_db)}
            command = COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", "DATABASE_URL", "migrate"]
            with ThreadPoolExecutor(max_workers=2) as pool:
                runs = [
                    pool.submit(subprocess.run, command, env=env, capture_output=True, text=True, timeout=45)
                    for _ in range(2)
                ]
                for run in runs:
                    res = run.result()
                    self.assertEqual(res.returncode, 0, res.stderr)

            self.assert_schema_v6(scratch_db)

            self.assertEqual(sql("""
                SELECT column_name, data_type, is_nullable, coalesce(column_default, '')
                FROM information_schema.columns WHERE table_schema='public' AND table_name='conversations'
                AND column_name IN ('created_at','provision_creator','client_key','provision_hash')
                ORDER BY column_name;
            """, database=scratch_db).splitlines(), [
                "client_key|text|YES|", "created_at|timestamp with time zone|NO|now()",
                "provision_creator|text|YES|", "provision_hash|text|YES|",
            ])
            checks = sql("""
                SELECT pg_get_constraintdef(oid) FROM pg_constraint
                WHERE conrelid='public.conversations'::regclass AND contype='c';
            """, database=scratch_db)
            self.assertIn("CHECK (isfinite(created_at))", checks)
            self.assertIn("num_nonnulls(provision_creator, client_key, provision_hash) = 0", checks)
            self.assertIn("num_nonnulls(provision_creator, client_key, provision_hash) = 3", checks)
            invite_constraints = sql("""
                SELECT pg_get_constraintdef(oid) FROM pg_constraint
                WHERE conrelid='public.invitations'::regclass;
            """, database=scratch_db)
            for constraint in (
                "PRIMARY KEY (app, id)", "FOREIGN KEY (app, conversation) REFERENCES conversations(app, id)",
                "expires_at > created_at", "expires_at > resolved_at", "(resolved_at IS NULL)",
            ):
                self.assertIn(constraint, invite_constraints)
            for table, name, unique, columns, where in (
                ("conversations", "conversations_provision_key", "UNIQUE ", "app, provision_creator, client_key",
                 "(client_key IS NOT NULL)"),
                ("conversations", "conversations_public_page", "", "app, created_at DESC, id DESC",
                 "((kind = 'group'::text) AND (visibility = 'public'::text))"),
                ("conversations", "conversations_public_admission_page", "", "app, admission, created_at DESC, id DESC",
                 "((kind = 'group'::text) AND (visibility = 'public'::text))"),
                ("invitations", "invitations_one_pending", "UNIQUE ", "app, conversation, invitee",
                 "(status = 'pending'::text)"),
                ("invitations", "invitations_invitee_pending", "", "app, invitee, created_at DESC, id DESC",
                 "(status = 'pending'::text)"),
                ("invitations", "invitations_conversation_pending", "", "app, conversation, created_at DESC, id DESC",
                 "(status = 'pending'::text)"),
            ):
                with self.subTest(index=name):
                    self.assertEqual(sql(f"""
                        SELECT indexdef FROM pg_indexes WHERE schemaname='public' AND indexname='{name}';
                    """, database=scratch_db),
                        f"CREATE {unique}INDEX {name} ON public.{table} USING btree ({columns}) WHERE {where}")
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def test_legacy_schema_backfill(self):
        scratch_db = f"scratch_{uuid.uuid4().hex[:12]}"
        direct, open_group, managed_group = (uuid.uuid4() for _ in range(3))
        foundation_sql = (MIGRATION_DIR / MIGRATION_FILES[0]).read_text(encoding="utf-8")
        sql(f"CREATE DATABASE {scratch_db} OWNER messaging;", database="postgres")
        try:
            sql(f"""
                BEGIN;
                SET LOCAL ROLE messaging;
                {foundation_sql}
                CREATE TABLE schema_versions (version integer PRIMARY KEY);
                INSERT INTO schema_versions(version) VALUES (1);
                INSERT INTO conversations(app,id,kind,visibility,admission,direct_pair,last_seq) VALUES
                    ('demo','{direct}','direct','private','managed','agent:a|human:a',1),
                    ('demo','{open_group}','group','public','open',NULL,1),
                    ('demo','{managed_group}','group','private','managed',NULL,1);
                INSERT INTO members(app,conversation,principal)
                    SELECT app,id,principal FROM conversations
                    CROSS JOIN (VALUES ('human:a'), ('agent:a')) AS participants(principal);
                INSERT INTO messages(app,conversation,seq,sender,client_key,body)
                    SELECT app,id,1,'human:a','legacy',kind || ' ' || admission FROM conversations;
                INSERT INTO outbox(app,conversation,seq,event_type)
                    SELECT app,conversation,seq,'message.created.v1' FROM messages;
                COMMIT;
            """, database=scratch_db)
            cols_before = sql(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'schema_versions' ORDER BY column_name;",
                database=scratch_db,
            ).splitlines()
            self.assertEqual(cols_before, ["version"])
            self.assertEqual(sql("SELECT DISTINCT role FROM members", database=scratch_db), "member")
            before = self.legacy_rows(scratch_db)
            self.assertEqual([len(rows) for rows in before.values()], [3, 6, 3, 3])

            self.assert_upgrade(scratch_db, 1, before)
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def test_v2_to_v3_upgrade(self):
        scratch_db = f"scratch_{uuid.uuid4().hex[:12]}"
        migrations = [(MIGRATION_DIR / name).read_text(encoding="utf-8") for name in MIGRATION_FILES[:2]]
        versions = ", ".join(f"({i}, '{hashlib.sha256(ddl.encode()).hexdigest()}')"
                             for i, ddl in enumerate(migrations, start=1))
        sql(f"CREATE DATABASE {scratch_db} OWNER messaging;", database="postgres")
        try:
            sql(f"""
                BEGIN;
                SET LOCAL ROLE messaging;
                {migrations[0]}
                {migrations[1]}
                CREATE TABLE schema_versions (
                    version integer PRIMARY KEY, checksum text, applied_at timestamptz NOT NULL DEFAULT now()
                );
                INSERT INTO schema_versions(version,checksum) VALUES {versions};
                INSERT INTO conversations(app,kind,visibility,admission,direct_pair,last_seq) VALUES
                    ('demo','direct','private','managed','agent:a|human:a',1),
                    ('demo','group','public','open',NULL,1),
                    ('demo','group','public','managed',NULL,1),
                    ('demo','group','private','open',NULL,1),
                    ('demo','group','private','managed',NULL,1);
                INSERT INTO members(app,conversation,principal,role)
                    SELECT app,id,principal,
                        CASE WHEN kind='group' AND principal='human:a' THEN 'manager' ELSE 'member' END
                    FROM conversations CROSS JOIN (VALUES ('human:a'), ('agent:a')) AS participants(principal);
                INSERT INTO messages(app,conversation,seq,sender,client_key,body)
                    SELECT app,id,1,'human:a','legacy',kind || ' ' || admission FROM conversations;
                INSERT INTO outbox(app,conversation,seq,event_type)
                    SELECT app,conversation,seq,'message.created.v1' FROM messages;
                COMMIT;
            """, database=scratch_db)
            before = self.legacy_rows(scratch_db)
            self.assertEqual([len(rows) for rows in before.values()], [5, 10, 5, 5])
            old_registry = sql("SELECT * FROM schema_versions ORDER BY version;", database=scratch_db)
            self.assert_upgrade(scratch_db, 2, before)
            self.assertEqual(sql("SELECT * FROM schema_versions WHERE version < 3 ORDER BY version;",
                                 database=scratch_db), old_registry)

            public = [row for row in reversed(before["conversations"]) if row["visibility"] == "public"]
            self.assertEqual(len(public), 2)
            with self.disposable_api(database=scratch_db) as base:
                reader = self.app_client(base, "demo", "human", "new", "discover")
                first = reader.discover(limit=1)
                second = reader.discover(limit=1, cursor=first["next_cursor"])
            items = first["conversations"] + second["conversations"]
            self.assertEqual([item["id"] for item in items], [row["id"] for row in public])
            self.assertEqual(items[0]["created_at"], items[1]["created_at"])
            self.assertNotIn("next_cursor", second)
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def test_v3_to_v4_upgrade(self):
        scratch_db = f"scratch_{uuid.uuid4().hex[:12]}"
        room = uuid.uuid4()
        migrations = [(MIGRATION_DIR / name).read_text(encoding="utf-8") for name in MIGRATION_FILES[:3]]
        versions = ", ".join(f"({i}, '{hashlib.sha256(ddl.encode()).hexdigest()}')"
                             for i, ddl in enumerate(migrations, start=1))
        sql(f"CREATE DATABASE {scratch_db} OWNER messaging;", database="postgres")
        try:
            sql(f"""
                BEGIN;
                SET LOCAL ROLE messaging;
                {migrations[0]}
                {migrations[1]}
                {migrations[2]}
                CREATE TABLE schema_versions (
                    version integer PRIMARY KEY, checksum text, applied_at timestamptz NOT NULL DEFAULT now()
                );
                INSERT INTO schema_versions(version,checksum) VALUES {versions};
                INSERT INTO conversations(app,id,kind,visibility,admission,last_seq)
                    VALUES ('demo','{room}','group','private','managed',2);
                INSERT INTO members(app,conversation,principal,role) VALUES
                    ('demo','{room}','human:a','manager'), ('demo','{room}','agent:a','member');
                INSERT INTO messages(app,conversation,seq,sender,client_key,body) VALUES
                    ('demo','{room}',1,'human:a','legacy-published','already published history'),
                    ('demo','{room}',2,'human:a','legacy-pending','still pending history');
                INSERT INTO outbox(app,conversation,seq,event_type,created_at,published_at) VALUES
                    ('demo','{room}',1,'message.created.v1',
                     '2026-01-02 03:04:05.123456+00','2026-01-02 03:04:06.654321+00'),
                    ('demo','{room}',2,'message.created.v1','2026-01-02 03:04:07.000001+00',NULL);
                COMMIT;
            """, database=scratch_db)
            before = self.legacy_rows(scratch_db)
            self.assertEqual([len(rows) for rows in before.values()], [1, 2, 2, 2])
            old_registry = sql("SELECT * FROM schema_versions ORDER BY version;", database=scratch_db)
            self.assert_upgrade(scratch_db, 3, before)
            self.assertEqual(
                sql("SELECT * FROM schema_versions WHERE version < 4 ORDER BY version;", database=scratch_db),
                old_registry,
            )
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def test_v4_to_v5_upgrade(self):
        scratch_db = f"scratch_{uuid.uuid4().hex[:12]}"
        main, quiet, late = (str(uuid.uuid4()) for _ in range(3))
        # Multibyte, HTML-significant and escape-prone bytes: the SQL backfill and
        # Go must hash the same UTF-8 frame.
        fresh_text = 'fresh é 日本語 😀 <b>&amp;</b> "quoted" \\ back\u2028line\n\ttab'
        fresh_sql = f"convert_from(decode('{fresh_text.encode().hex()}','hex'),'UTF8')"
        quiet_created = "2026-01-02T03:04:05.123456Z"
        migrations = [(MIGRATION_DIR / name).read_text(encoding="utf-8") for name in MIGRATION_FILES[:4]]
        versions = ", ".join(f"({i}, '{hashlib.sha256(ddl.encode()).hexdigest()}')"
                             for i, ddl in enumerate(migrations, start=1))
        sql(f"CREATE DATABASE {scratch_db} OWNER messaging;", database="postgres")
        try:
            # "other" reuses the main room's ID, so a backfill that joins without
            # the application would mix the two. "late" has a message older than
            # its room, which exercises the GREATEST branch of last_activity_at.
            sql(f"""
                BEGIN;
                SET LOCAL ROLE messaging;
                {''.join(migrations)}
                CREATE TABLE schema_versions (
                    version integer PRIMARY KEY, checksum text, applied_at timestamptz NOT NULL DEFAULT now()
                );
                INSERT INTO schema_versions(version,checksum) VALUES {versions};
                INSERT INTO conversations(app,id,kind,visibility,admission,last_seq,created_at) VALUES
                    ('demo','{main}','group','private','managed',3,now() - interval '1 day'),
                    ('demo','{quiet}','group','private','managed',0,'{quiet_created}'),
                    ('demo','{late}','group','private','managed',1,now() - interval '10 minutes'),
                    ('other','{main}','group','private','managed',1,now() - interval '3 days');
                INSERT INTO members(app,conversation,principal,role) VALUES
                    ('demo','{main}','human:a','manager'), ('demo','{main}','human:b','member'),
                    ('demo','{main}','agent:c','member'), ('demo','{quiet}','human:a','manager'),
                    ('demo','{late}','human:a','manager'), ('other','{main}','human:a','manager');
                INSERT INTO messages(app,conversation,seq,sender,client_key,body) VALUES
                    ('demo','{main}',1,'human:a','v4-historical','historical text'),
                    ('demo','{main}',2,'human:a','v4-fresh',{fresh_sql}),
                    ('demo','{main}',3,'human:b','v4-orphan','no outbox row'),
                    ('demo','{late}',1,'human:a','v4-late','older than its room'),
                    ('other','{main}',1,'human:a','v4-historical','another application');
                INSERT INTO outbox(app,conversation,seq,event_type,created_at,published_at,next_attempt_at) VALUES
                    ('demo','{main}',1,'message.created.v1',now() - interval '5 minutes',now(),NULL),
                    ('demo','{main}',2,'message.created.v1',now(),NULL,now()),
                    ('demo','{late}',1,'message.created.v1',now() - interval '20 minutes',now(),NULL),
                    ('other','{main}',1,'message.created.v1',now() - interval '2 days',now(),NULL);
                COMMIT;
            """, database=scratch_db)
            old_registry = sql("SELECT * FROM schema_versions ORDER BY version;", database=scratch_db)
            self.assert_rejects_schema(scratch_db, 4, ("api", "worker", "edge"))

            # Stamp the fresh message as late as possible: it must still be inside
            # the 30 second recall window once the v5 API is up.
            stamped = monotonic()
            sql(f"""
                UPDATE outbox SET created_at=statement_timestamp(), next_attempt_at=statement_timestamp()
                WHERE app='demo' AND conversation='{main}' AND seq=2;
            """, database=scratch_db)
            before = self.legacy_rows(scratch_db)
            self.assertEqual([len(rows) for rows in before.values()], [4, 6, 5, 4])
            env = {**os.environ, "DATABASE_URL": scratch_database_url(scratch_db)}
            migrate = COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", "DATABASE_URL", "migrate"]
            res = subprocess.run(migrate, env=env, capture_output=True, text=True, timeout=45)
            self.assertEqual(res.returncode, 0, res.stderr)
            # Inspect backfilled data before any v5 write touches it, keeping
            # DDL/catalog checks after the 30s recall window to avoid host-load flakes.
            self.assert_v5_backfill(scratch_db)
            self.assertEqual(self.legacy_rows(scratch_db), before)

            with self.disposable_api(database=scratch_db) as base:
                alice = self.app_client(base, "demo", "human", "a", "send history")
                bob = self.app_client(base, "demo", "human", "b", "send history")
                status, tombstone = self.http_response(alice, "POST", alice.path(main) + "/messages/2/redact")
                self.assertEqual(status, 200, f"{tombstone} {monotonic() - stamped:.1f}s after the v4 write")
                self.assertEqual(set(tombstone), {"id", "seq", "sender", "created_at", "redacted_at"})
                self.assertEqual((tombstone["seq"], tombstone["sender"]), (2, "human:a"))

                def replay(actor, key, body, **extra):
                    payload = json.dumps(dict(client_key=key, text=body, **extra)).encode()
                    return self.http_response(actor, "POST", actor.path(main) + "/messages", payload)

                conflict = (409, {"error": "key_conflict"})
                expired = (409, {"error": "recall_window_expired"})
                self.assertEqual(replay(alice, "v4-fresh", fresh_text), (200, tombstone))
                self.assertEqual(replay(alice, "v4-fresh", fresh_text + "!"), conflict)
                self.assertEqual(replay(alice, "v4-fresh", fresh_text, reply_to_seq=1), conflict)
                self.assertEqual(replay(alice, "v4-fresh", fresh_text, metadata={}), conflict)

                self.assertEqual(
                    self.http_response(alice, "POST", alice.path(main) + "/messages/1/redact"), expired)
                status, historical = replay(alice, "v4-historical", "historical text")
                self.assertEqual((status, set(historical)), (200, {"id", "seq", "sender", "created_at", "text"}))
                self.assertEqual(replay(alice, "v4-historical", "historical text?"), conflict)
                self.assertEqual(
                    self.http_response(bob, "POST", bob.path(main) + "/messages/3/redact"), expired)
                status, orphan = replay(bob, "v4-orphan", "no outbox row")
                self.assertEqual((status, orphan["seq"]), (200, 3))

                room_created, historical_sent, fresh_sent = sql(f"""
                    SELECT {sql_timestamp('created_at')} FROM conversations WHERE app='demo' AND id='{main}';
                    SELECT {sql_timestamp('created_at')} FROM outbox
                    WHERE app='demo' AND conversation='{main}' AND event_type='message.created.v1' ORDER BY seq;
                """, database=scratch_db).splitlines()
                # Backfilled from the outbox, or the room when there is no row; never from the migration clock.
                self.assertEqual(historical["created_at"], historical_sent)
                self.assertEqual(tombstone["created_at"], fresh_sent)
                self.assertEqual(orphan["created_at"], room_created)
                self.assertEqual(alice.history_page(main),
                                 {"messages": [historical, tombstone, orphan], "last_seq": 3})

                entry, = bob.list_conversations()["conversations"]
                self.assertEqual((entry["id"], entry["read_seq"], entry["unread_count"]), (main, 3, 0))
                self.assertEqual((entry["last_activity_at"], entry["last_message"]), (fresh_sent, orphan))
                inbox = alice.list_conversations()["conversations"]
                self.assertEqual([item["id"] for item in inbox], [main, late, quiet])
                self.assertEqual([item["unread_count"] for item in inbox], [0, 0, 0])
                self.assertNotIn("last_message", inbox[2])
                self.assertEqual(inbox[2]["last_activity_at"], quiet_created)
                self.assertEqual(inbox[1]["last_activity_at"], inbox[1]["created_at"])
                self.assertLess(inbox[1]["last_message"]["created_at"], inbox[1]["created_at"])

                after = alice.send(main, "v5-first", "after the upgrade")
                self.assertEqual(after["seq"], 4)

            self.assertEqual(sql("SELECT * FROM schema_versions WHERE version < 5 ORDER BY version;",
                                 database=scratch_db), old_registry)
            self.assert_schema_v6(scratch_db)
            state = self.database_snapshot(scratch_db)
            res = subprocess.run(migrate, env=env, capture_output=True, text=True, timeout=45)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(self.database_snapshot(scratch_db), state)
            self.assert_schema_v6(scratch_db)
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def test_v5_to_v6_upgrade(self):
        scratch_db = f"scratch_{uuid.uuid4().hex[:12]}"
        main, other_room = (str(uuid.uuid4()) for _ in range(2))
        migrations = [(MIGRATION_DIR / name).read_text(encoding="utf-8")
                      for name in MIGRATION_FILES[:5]]
        versions = ", ".join(f"({i}, '{hashlib.sha256(ddl.encode()).hexdigest()}')"
                             for i, ddl in enumerate(migrations, start=1))
        sql(f"CREATE DATABASE {scratch_db} OWNER messaging;", database="postgres")
        try:
            sql(f"""
                BEGIN;
                SET LOCAL ROLE messaging;
                {''.join(migrations)}
                CREATE TABLE schema_versions (
                    version integer PRIMARY KEY, checksum text, applied_at timestamptz NOT NULL DEFAULT now()
                );
                INSERT INTO schema_versions(version,checksum) VALUES {versions};
                INSERT INTO conversations(app,id,kind,visibility,admission,last_seq,created_at,last_activity_at) VALUES
                    ('demo','{main}','group','private','managed',3,
                     '2026-01-01 00:00:00+00','2026-01-02 03:04:08.123456+00'),
                    ('other','{other_room}','group','private','managed',1,
                     '2026-01-01 00:00:00+00','2026-01-02 03:04:09.123456+00');
                INSERT INTO members(app,conversation,principal,role,read_seq,joined_at) VALUES
                    ('demo','{main}','human:a','manager',3,'2026-01-01 00:00:00+00'),
                    ('demo','{main}','human:b','member',1,'2026-01-01 00:00:00+00'),
                    ('demo','{main}','agent:c','member',0,'2026-01-01 00:00:00+00'),
                    ('other','{other_room}','human:a','manager',1,'2026-01-01 00:00:00+00');
                INSERT INTO messages(app,conversation,seq,sender,client_key,body,created_at,redacted_at,reply_to_seq,mentions,metadata,send_hash) VALUES
                    ('demo','{main}',1,'human:a','v5-redacted',NULL,
                     '2026-01-02 03:04:05.123456+00','2026-01-02 03:04:06.123456+00',
                     NULL,'{{}}'::text[],NULL,repeat('a',64)),
                    ('demo','{main}',2,'human:b','v5-reply','v5 reply body',
                     '2026-01-02 03:04:07.123456+00',NULL,
                     1,'{{human:a,agent:c}}'::text[],'{{"source":"v5","n":9007199254740991}}'::jsonb,repeat('b',64)),
                    ('demo','{main}',3,'human:a','v5-plain','v5 final',
                     '2026-01-02 03:04:08.123456+00',NULL,NULL,'{{}}'::text[],NULL,repeat('c',64)),
                    ('other','{other_room}',1,'human:a','v5-other','other app message',
                     '2026-01-02 03:04:09.123456+00',NULL,NULL,'{{}}'::text[],NULL,repeat('d',64));
                INSERT INTO outbox(app,conversation,seq,event_type,created_at,published_at,next_attempt_at) VALUES
                    ('demo','{main}',1,'message.created.v1',
                     '2026-01-02 03:04:05.123456+00','2026-01-02 03:04:05.500000+00',NULL),
                    ('demo','{main}',1,'message.redacted.v1',
                     '2026-01-02 03:04:06.123456+00',NULL,'2026-01-02 03:04:06.123456+00'),
                    ('demo','{main}',2,'message.created.v1',
                     '2026-01-02 03:04:07.123456+00',NULL,'2026-01-02 03:04:07.123456+00'),
                    ('demo','{main}',3,'message.created.v1',
                     '2026-01-02 03:04:08.123456+00',NULL,'2026-01-02 03:04:08.123456+00'),
                    ('other','{other_room}',1,'message.created.v1',
                     '2026-01-02 03:04:09.123456+00',NULL,'2026-01-02 03:04:09.123456+00');
                COMMIT;
            """, database=scratch_db)
            old_registry = sql("SELECT * FROM schema_versions ORDER BY version;", database=scratch_db)
            before = self.legacy_rows(scratch_db)
            self.assertEqual([len(rows) for rows in before.values()], [2, 4, 4, 5])
            self.assert_rejects_schema(scratch_db, 5, ("api", "worker", "edge", "sweep"))

            env = {**os.environ, "DATABASE_URL": scratch_database_url(scratch_db)}
            migrate = COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", "DATABASE_URL", "migrate"]
            res = subprocess.run(migrate, env=env, capture_output=True, text=True, timeout=45)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assert_schema_v6(scratch_db)
            self.assertEqual(self.legacy_rows(scratch_db), before)
            self.assertEqual(sql("SELECT count(*) FROM members WHERE joined_seq <> 0;",
                                 database=scratch_db), "0")
            self.assertEqual(sql("""
                SELECT app, last_event_seq, trim_seq FROM app_event_streams ORDER BY app COLLATE "C";
            """, database=scratch_db).splitlines(), ["demo|0|0", "other|0|0"])
            self.assertEqual(sql("SELECT count(*) FROM durable_events;", database=scratch_db), "0")

            with self.disposable_api(database=scratch_db, app="demo") as base:
                alice = self.app_client(base, "demo", "human", "a", "send history")
                page = alice.history_page(main)
                self.assertEqual(page["last_seq"], 3)
                self.assertEqual([message["seq"] for message in page["messages"]], [1, 2, 3])
                tombstone, reply, plain = page["messages"]
                self.assertEqual(set(tombstone), {"id", "seq", "sender", "created_at", "redacted_at"})
                self.assertEqual(
                    (tombstone["seq"], tombstone["sender"], tombstone["created_at"],
                     tombstone["redacted_at"]),
                    (1, "human:a", "2026-01-02T03:04:05.123456Z", "2026-01-02T03:04:06.123456Z"),
                )
                self.assertEqual(
                    (reply["seq"], reply["sender"], reply["text"], reply["reply_to_seq"],
                     reply["mentions"], reply["metadata"], reply["created_at"]),
                    (2, "human:b", "v5 reply body", 1, ["human:a", "agent:c"],
                     {"source": "v5", "n": 9007199254740991}, "2026-01-02T03:04:07.123456Z"),
                )
                self.assertEqual(
                    (plain["seq"], plain["sender"], plain["text"]),
                    (3, "human:a", "v5 final"),
                )

                agent = self.app_client(base, "demo", "agent", "c", "events:consume send history")
                sent = alice.send(main, "v6-first", "after upgrade")
                self.assertEqual((sent["seq"], sent["sender"], sent["text"]),
                                 (4, "human:a", "after upgrade"))
                self.assertEqual(sql("SELECT count(*) FROM durable_events;", database=scratch_db), "1")
                status, subscription = self.http_response(
                    agent, "POST", "/v1/subscriptions",
                    json.dumps({"name": "upgrade-sub", "start_mode": "join_floor"}).encode(),
                )
                self.assertEqual(status, 201, subscription)
                self.assertEqual(
                    (subscription["principal"], subscription["start_mode"], subscription["start_seq"],
                     subscription["trim_seq"], subscription["created_head_seq"],
                     subscription["scan_seq"], subscription["ack_seq"],
                     subscription["last_event_seq"]),
                    ("agent:c", "join_floor", 0, 0, 1, 0, 0, 1),
                )
                lease = agent.lease_deliveries(agent.token(), subscription["id"], limit=10)
                self.assertEqual(len(lease["deliveries"]), 1, lease)
                delivered = lease["deliveries"][0]
                outbox_id = sql(f"""
                    SELECT id FROM outbox WHERE app='demo' AND conversation='{main}'
                      AND seq=4 AND event_type='message.created.v1';
                """, database=scratch_db)
                self.assertEqual(delivered["event_type"], "message.created.v1")
                self.assertEqual(delivered["event_id"], outbox_id.lower())
                self.assertEqual((delivered["conversation_id"], delivered["seq"]), (main, 4))
                self.assertEqual(delivered["message"], sent)

            self.assertEqual(
                sql("SELECT * FROM schema_versions WHERE version < 6 ORDER BY version;",
                    database=scratch_db),
                old_registry,
            )
            self.assert_schema_v6(scratch_db)
            state = self.database_snapshot(scratch_db)
            res = subprocess.run(migrate, env=env, capture_output=True, text=True, timeout=45)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(self.database_snapshot(scratch_db), state)
            self.assert_schema_v6(scratch_db)
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def assert_rejects_schema(self, database, source_version, services):
        env = {
            **os.environ,
            "DATABASE_URL": scratch_database_url(database),
            "APP_ID": "demo",
            "REDIS_URL": "redis://worker:dummy@redis:6379/0",
        }
        run = COMPOSE + ["run", "--rm", "--no-deps", "-T",
                         "-e", "DATABASE_URL", "-e", "APP_ID", "-e", "REDIS_URL"]
        for service in services:
            args = ["api", "sweep"] if service == "sweep" else [service]
            rejected = subprocess.run(run + args, env=env, capture_output=True, text=True, timeout=45)
            self.assertNotEqual(rejected.returncode, 0, f"{service} accepted an incompatible schema")
            self.assertTrue(
                any(entry.get("reason") == "database compatibility check failed"
                    and entry.get("category") == "unsupported_schema"
                    and entry.get("migration_version") == source_version
                    for entry in parse_json_logs(rejected.stderr)),
                f"expected unsupported_schema migration_version={source_version} log from {service}, "
                f"got: {rejected.stderr}",
            )

    @staticmethod
    def database_snapshot(database):
        return sql("\n".join(
            f"SELECT '{table}', to_jsonb(t) FROM {table} AS t ORDER BY to_jsonb(t)::text;"
            for table in PUBLIC_TABLES
        ), database=database)

    def assert_v5_backfill(self, database):
        """Every pre-v5 row carries exactly the values migration 005 promises."""
        self.assertEqual(sql("""
            SELECT count(*) FROM members m JOIN conversations c ON c.app=m.app AND c.id=m.conversation
            WHERE m.read_seq <> c.last_seq OR m.joined_at <> c.created_at;
        """, database=database), "0")
        self.assertEqual(sql("""
            SELECT count(*) FROM conversations c WHERE c.last_activity_at <> GREATEST(c.created_at, COALESCE(
                (SELECT max(m.created_at) FROM messages m WHERE m.app=c.app AND m.conversation=c.id), c.created_at));
        """, database=database), "0")
        self.assertEqual(sql("""
            SELECT count(*) FROM messages m
            JOIN conversations c ON c.app=m.app AND c.id=m.conversation
            LEFT JOIN outbox o ON o.app=m.app AND o.conversation=m.conversation AND o.seq=m.seq
                AND o.event_type='message.created.v1'
            WHERE m.created_at <> COALESCE(o.created_at, c.created_at) OR m.redacted_at IS NOT NULL
                OR m.reply_to_seq IS NOT NULL OR cardinality(m.mentions) <> 0 OR m.metadata IS NOT NULL;
        """, database=database), "0")
        hashes = sql("SELECT id, send_hash, encode(convert_to(body,'UTF8'),'hex') FROM messages ORDER BY id;",
                     database=database).splitlines()
        self.assertTrue(hashes)
        for line in hashes:
            message_id, send_hash, body = line.split("|")
            self.assertEqual(send_hash, legacy_send_hash(message_id, bytes.fromhex(body)), message_id)

    def assert_upgrade(self, database, source_version, before):
        self.assert_rejects_schema(database, source_version, ("api", "worker", "edge", "sweep"))
        env = {**os.environ, "DATABASE_URL": scratch_database_url(database)}
        migrate = COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", "DATABASE_URL", "migrate"]
        first_upgrade = None
        for _ in range(2):
            res = subprocess.run(migrate, env=env, capture_output=True, text=True, timeout=45)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assert_schema_v6(database)
            self.assert_v5_backfill(database)
            self.assertEqual(self.legacy_rows(database), before)
            self.assertEqual(sql("""
                SELECT bool_and(isfinite(created_at) AND num_nonnulls(provision_creator, client_key, provision_hash) = 0)
                FROM conversations;
            """, database=database), "t")
            self.assertEqual(sql("SELECT count(*) FROM invitations;", database=database), "0")
            self.assertEqual(sql("SELECT count(*) FROM retired_provision_keys;", database=database), "0")
            self.assertEqual(sql("""
                SELECT COALESCE(bool_and(
                    next_attempt_at IS NOT NULL AND next_attempt_at <= statement_timestamp()
                    AND attempt_count = 0 AND lease_token IS NULL AND leased_until IS NULL
                ), true) FROM outbox WHERE published_at IS NULL;
            """, database=database), "t")
            self.assertEqual(sql("""
                SELECT COALESCE(bool_and(
                    next_attempt_at IS NULL AND attempt_count = 0
                    AND lease_token IS NULL AND leased_until IS NULL
                ), true) FROM outbox WHERE published_at IS NOT NULL;
            """, database=database), "t")
            published = {}
            for line in sql("""
                SELECT app, conversation, seq, to_jsonb(t)->>'published_at' FROM outbox AS t
                WHERE published_at IS NOT NULL ORDER BY app, conversation, seq;
            """, database=database).splitlines():
                app, conversation, seq, value = line.split("|")
                published[(app, conversation, int(seq))] = value
            self.assertEqual(published, {
                (row["app"], row["conversation"], row["seq"]): row["published_at"]
                for row in before["outbox"] if row["published_at"] is not None
            })
            upgraded = self.database_snapshot(database)
            if first_upgrade is None:
                first_upgrade = upgraded
            else:
                self.assertEqual(upgraded, first_upgrade)

    def assert_schema_v6(self, database):
        def rows(query):
            return sql(query, database=database).splitlines()

        self.assertEqual(
            rows("SELECT version, checksum, applied_at IS NOT NULL FROM schema_versions ORDER BY version;"),
            [f"{version}|{hashlib.sha256((MIGRATION_DIR / name).read_bytes()).hexdigest()}|t"
             for version, name in enumerate(MIGRATION_FILES, start=1)],
        )
        self.assertEqual(rows("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema='public' ORDER BY table_name::text COLLATE "C";
        """), list(PUBLIC_TABLES))
        self.assertEqual(rows("""
            SELECT column_name, data_type, is_nullable, coalesce(column_default, '')
            FROM information_schema.columns
            WHERE table_schema='public' AND table_name='outbox'
              AND column_name IN ('attempt_count','next_attempt_at','leased_until','lease_token')
            ORDER BY column_name;
        """), [
            "attempt_count|bigint|NO|0",
            "lease_token|uuid|YES|",
            "leased_until|timestamp with time zone|YES|",
            "next_attempt_at|timestamp with time zone|YES|now()",
        ])
        self.assertEqual(rows("""
            SELECT table_name, column_name, udt_name, is_nullable, coalesce(column_default, ''),
                   coalesce(collation_name, '')
            FROM information_schema.columns
            WHERE table_schema='public' AND (table_name = 'retired_provision_keys' OR (table_name, column_name) IN (
                ('conversations','last_activity_at'), ('members','read_seq'), ('members','joined_at'),
                ('members','joined_seq'),
                ('messages','body'), ('messages','created_at'), ('messages','redacted_at'),
                ('messages','reply_to_seq'), ('messages','mentions'), ('messages','metadata'),
                ('messages','send_hash')))
            ORDER BY table_name, column_name;
        """), [
            "conversations|last_activity_at|timestamptz|NO|now()|",
            "members|joined_at|timestamptz|NO|now()|",
            "members|joined_seq|int8|NO|0|",
            "members|read_seq|int8|NO|0|",
            "messages|body|text|YES||",
            "messages|created_at|timestamptz|NO|now()|",
            "messages|mentions|_text|NO|'{}'::text[]|C",
            "messages|metadata|jsonb|YES||",
            "messages|redacted_at|timestamptz|YES||",
            "messages|reply_to_seq|int8|YES||",
            "messages|send_hash|text|NO||C",
            "retired_provision_keys|app|text|NO||",
            "retired_provision_keys|client_key|text|NO||C",
            "retired_provision_keys|provision_creator|text|NO||C",
            "retired_provision_keys|provision_hash|text|NO||C",
            "retired_provision_keys|retired_at|timestamptz|NO|now()|",
        ])
        self.assertEqual(rows("""
            SELECT table_name, column_name, udt_name, is_nullable, coalesce(column_default, ''),
                   coalesce(collation_name, '')
            FROM information_schema.columns
            WHERE table_schema='public' AND table_name IN (
                'app_event_streams', 'durable_events', 'durable_event_targets',
                'consumer_subscriptions', 'consumer_deliveries')
            ORDER BY table_name::text COLLATE "C", ordinal_position;
        """), [
            "app_event_streams|app|text|NO||C",
            "app_event_streams|last_event_seq|int8|NO|0|",
            "app_event_streams|trim_seq|int8|NO|0|",
            "app_event_streams|trimmed_at|timestamptz|YES||",
            "app_event_streams|updated_at|timestamptz|NO|now()|",
            "consumer_deliveries|subscription_id|uuid|NO||",
            "consumer_deliveries|app|text|NO||C",
            "consumer_deliveries|event_seq|int8|NO||",
            "consumer_deliveries|event_id|uuid|NO||",
            "consumer_deliveries|event_type|text|NO||C",
            "consumer_deliveries|conversation|uuid|NO||",
            "consumer_deliveries|conversation_kind|text|NO||C",
            "consumer_deliveries|seq|int8|NO||",
            "consumer_deliveries|message_id|uuid|YES||",
            "consumer_deliveries|sender|text|YES||C",
            "consumer_deliveries|reply_to_seq|int8|YES||",
            "consumer_deliveries|mentions|_text|NO|'{}'::text[]|C",
            "consumer_deliveries|event_created_at|timestamptz|NO||",
            "consumer_deliveries|state|text|NO||C",
            "consumer_deliveries|attempt_count|int4|NO|0|",
            "consumer_deliveries|requeue_count|int4|NO|0|",
            "consumer_deliveries|requeued_from_terminal|bool|NO|false|",
            "consumer_deliveries|next_attempt_at|timestamptz|YES||",
            "consumer_deliveries|leased_until|timestamptz|YES||",
            "consumer_deliveries|lease_token|uuid|YES||",
            "consumer_deliveries|acked_lease_token|uuid|YES||",
            "consumer_deliveries|last_error_code|text|YES||C",
            "consumer_deliveries|created_at|timestamptz|NO|now()|",
            "consumer_deliveries|updated_at|timestamptz|NO|now()|",
            "consumer_deliveries|terminal_at|timestamptz|YES||",
            "consumer_subscriptions|id|uuid|NO|gen_random_uuid()|",
            "consumer_subscriptions|app|text|NO||C",
            "consumer_subscriptions|name|text|NO||C",
            "consumer_subscriptions|principal|text|YES||C",
            "consumer_subscriptions|scope_kind|text|NO||C",
            "consumer_subscriptions|event_types|_text|NO||C",
            "consumer_subscriptions|start_mode|text|NO||C",
            "consumer_subscriptions|start_seq|int8|NO||",
            "consumer_subscriptions|created_head_seq|int8|NO||",
            "consumer_subscriptions|scan_seq|int8|NO||",
            "consumer_subscriptions|ack_seq|int8|NO||",
            "consumer_subscriptions|max_attempts|int4|NO|5|",
            "consumer_subscriptions|default_visibility_ms|int4|NO|30000|",
            "consumer_subscriptions|created_at|timestamptz|NO|now()|",
            "consumer_subscriptions|updated_at|timestamptz|NO|now()|",
            "durable_event_targets|insert_order|int8|NO||",
            "durable_event_targets|app|text|NO||C",
            "durable_event_targets|principal|text|NO||C",
            "durable_events|insert_order|int8|NO||",
            "durable_events|event_id|uuid|NO|gen_random_uuid()|",
            "durable_events|app|text|NO||C",
            "durable_events|event_seq|int8|YES||",
            "durable_events|event_type|text|NO||C",
            "durable_events|conversation|uuid|NO||",
            "durable_events|conversation_kind|text|NO||C",
            "durable_events|seq|int8|NO||",
            "durable_events|message_id|uuid|YES||",
            "durable_events|sender|text|YES||C",
            "durable_events|reply_to_seq|int8|YES||",
            "durable_events|mentions|_text|NO|'{}'::text[]|C",
            "durable_events|created_at|timestamptz|NO|now()|",
        ])
        self.assertEqual(rows("""
            SELECT is_identity, identity_generation FROM information_schema.columns
            WHERE table_schema='public' AND table_name='durable_events' AND column_name='insert_order';
        """), ["YES|ALWAYS"])

        constraints = {}
        for line in rows("""
            SELECT conrelid::regclass, conname, contype, confdeltype, condeferrable, pg_get_constraintdef(oid)
            FROM pg_constraint WHERE connamespace='public'::regnamespace AND conrelid <> 0 ORDER BY 1, 2;
        """):
            table, name, kind, on_delete, deferrable, definition = line.split("|", 5)
            constraints.setdefault(table, {})[name] = (kind, on_delete, deferrable, definition)
        # messages_body_check is gone: exactly these remain.
        self.assertEqual(set(constraints["messages"]), {
            "messages_app_conversation_fkey", "messages_app_conversation_sender_client_key_key",
            "messages_finite_timestamps", "messages_id_key", "messages_mentions_bounds",
            "messages_metadata_object", "messages_pkey", "messages_redaction_state",
            "messages_reply_to_bounds", "messages_reply_to_fk", "messages_send_hash_hex",
            "messages_seq_check",
        })
        # NO ACTION ('a'), not RESTRICT: one statement may delete a whole reply chain.
        self.assertEqual(constraints["messages"]["messages_reply_to_fk"], (
            "f", "a", "f",
            "FOREIGN KEY (app, conversation, reply_to_seq) REFERENCES messages(app, conversation, seq)",
        ))
        for table, name, fragments in (
            ("messages", "messages_redaction_state", (
                "redacted_at IS NULL", "body IS NOT NULL", "octet_length(body) >= 1",
                "octet_length(body) <= 8192", "body IS NULL",
                "reply_to_seq IS NULL", "cardinality(mentions) = 0", "metadata IS NULL")),
            ("messages", "messages_finite_timestamps", (
                "isfinite(created_at)", "isfinite(redacted_at)", "redacted_at >= created_at")),
            ("messages", "messages_send_hash_hex", ("send_hash ~ '^[0-9a-f]{64}$'",)),
            ("messages", "messages_reply_to_bounds", ("reply_to_seq > 0", "reply_to_seq < seq")),
            ("messages", "messages_mentions_bounds", (
                "cardinality(mentions) <= 32", "array_position(mentions, NULL::text) IS NULL",
                "array_ndims(mentions)")),
            ("messages", "messages_metadata_object", (
                "jsonb_typeof(metadata) = 'object'", "pg_column_size(metadata) <= 8192")),
            ("conversations", "conversations_last_activity_finite", (
                "isfinite(last_activity_at)", "last_activity_at >= created_at")),
            ("members", "members_read_seq_nonnegative", ("read_seq >= 0",)),
            ("members", "members_joined_at_finite", ("isfinite(joined_at)",)),
            ("members", "members_joined_seq_nonnegative", ("joined_seq >= 0",)),
        ):
            with self.subTest(constraint=name):
                kind, _, _, definition = constraints[table][name]
                self.assertEqual(kind, "c")
                for fragment in fragments:
                    self.assertIn(fragment, definition)
        retired = constraints["retired_provision_keys"]
        self.assertEqual(retired["retired_provision_keys_pkey"][3],
                         "PRIMARY KEY (app, provision_creator, client_key)")
        for name, fragment in (
            ("retired_provision_keys_provision_creator_check", "^service:[A-Za-z0-9._-]{1,128}$"),
            ("retired_provision_keys_client_key_check", "^[A-Za-z0-9._-]{1,128}$"),
            ("retired_provision_keys_provision_hash_check", "^[0-9a-f]{64}$"),
            ("retired_provision_keys_retired_at_check", "isfinite(retired_at)"),
        ):
            self.assertIn(fragment, retired[name][3], name)

        checks = {name: value[3] for name, value in constraints["outbox"].items() if value[0] == "c"}
        self.assertEqual(set(checks), {
            "outbox_attempt_count_nonnegative", "outbox_finite_timestamps", "outbox_lease_pair",
            "outbox_leased_state", "outbox_published_next_attempt", "outbox_valid_identifiers",
        })
        for name, fragments in (
            ("outbox_valid_identifiers",
             ("event_type", "seq > 0", "'message.created.v1'::text, 'message.redacted.v1'::text")),
            ("outbox_finite_timestamps", ("isfinite(created_at)", "isfinite(next_attempt_at)")),
            ("outbox_attempt_count_nonnegative", ("attempt_count >= 0",)),
            ("outbox_published_next_attempt", ("(published_at IS NULL) = (next_attempt_at IS NOT NULL)",)),
            ("outbox_lease_pair", ("(lease_token IS NULL) = (leased_until IS NULL)",)),
            ("outbox_leased_state", ("lease_token IS NULL", "next_attempt_at = leased_until")),
        ):
            for fragment in fragments:
                self.assertIn(fragment, checks[name], name)

        self.assertEqual(set(constraints["app_event_streams"]), {
            "app_event_streams_app_check", "app_event_streams_check",
            "app_event_streams_last_event_seq_check", "app_event_streams_pkey",
            "app_event_streams_trimmed_at_check", "app_event_streams_updated_at_check",
        })
        self.assertEqual(constraints["app_event_streams"]["app_event_streams_pkey"][3],
                         "PRIMARY KEY (app)")
        self.assertEqual(set(constraints["durable_events"]), {
            "durable_events_app_check", "durable_events_check",
            "durable_events_conversation_kind_check", "durable_events_created_at_check",
            "durable_events_event_id_key", "durable_events_event_seq_check",
            "durable_events_event_type_check", "durable_events_mentions_check",
            "durable_events_pkey", "durable_events_sender_check",
            "durable_events_seq_check", "durable_events_shape",
        })
        self.assertEqual(constraints["durable_events"]["durable_events_pkey"][3],
                         "PRIMARY KEY (insert_order)")
        self.assertEqual(constraints["durable_events"]["durable_events_event_id_key"][3],
                         "UNIQUE (event_id)")
        self.assertEqual(rows("""
            SELECT count(*) FROM pg_constraint
            WHERE conrelid='public.durable_events'::regclass AND contype='f';
        """), ["0"])
        self.assertFalse(any(kind == "f" for kind, *_ in constraints["durable_events"].values()))
        self.assertEqual(set(constraints["durable_event_targets"]), {
            "durable_event_targets_app_check", "durable_event_targets_insert_order_fkey",
            "durable_event_targets_pkey", "durable_event_targets_principal_check",
        })
        self.assertEqual(constraints["durable_event_targets"]["durable_event_targets_pkey"][3],
                         "PRIMARY KEY (insert_order, principal)")
        self.assertEqual(constraints["durable_event_targets"]
                         ["durable_event_targets_insert_order_fkey"][:3], ("f", "c", "f"))
        self.assertIn("REFERENCES durable_events(insert_order) ON DELETE CASCADE",
                      constraints["durable_event_targets"]
                      ["durable_event_targets_insert_order_fkey"][3])
        self.assertEqual(set(constraints["consumer_subscriptions"]), {
            "consumer_subscriptions_app_check", "consumer_subscriptions_check",
            "consumer_subscriptions_check1", "consumer_subscriptions_check2",
            "consumer_subscriptions_created_at_check",
            "consumer_subscriptions_default_visibility_ms_check",
            "consumer_subscriptions_event_types_check", "consumer_subscriptions_max_attempts_check",
            "consumer_subscriptions_name_check", "consumer_subscriptions_pkey",
            "consumer_subscriptions_scope_kind_check",
            "consumer_subscriptions_scope_principal", "consumer_subscriptions_start_mode_check",
            "consumer_subscriptions_start_seq_check", "consumer_subscriptions_updated_at_check",
        })
        self.assertEqual(constraints["consumer_subscriptions"]["consumer_subscriptions_pkey"][3],
                         "PRIMARY KEY (id)")
        self.assertEqual(set(constraints["consumer_deliveries"]), {
            "consumer_deliveries_app_check", "consumer_deliveries_attempt_count_check",
            "consumer_deliveries_check",
            "consumer_deliveries_conversation_kind_check", "consumer_deliveries_created_at_check",
            "consumer_deliveries_event_created_at_check", "consumer_deliveries_event_seq_check",
            "consumer_deliveries_event_type_check", "consumer_deliveries_last_error_code_check",
            "consumer_deliveries_leased_until_check", "consumer_deliveries_mentions_check",
            "consumer_deliveries_next_attempt_at_check", "consumer_deliveries_pkey",
            "consumer_deliveries_requeue_count_check",
            "consumer_deliveries_sender_check", "consumer_deliveries_seq_check",
            "consumer_deliveries_state_check", "consumer_deliveries_state_machine",
            "consumer_deliveries_subscription_id_event_id_key",
            "consumer_deliveries_subscription_id_fkey", "consumer_deliveries_terminal_at_check",
            "consumer_deliveries_updated_at_check",
        })
        self.assertEqual(constraints["consumer_deliveries"]["consumer_deliveries_pkey"][3],
                         "PRIMARY KEY (subscription_id, event_seq)")
        self.assertEqual(constraints["consumer_deliveries"]
                         ["consumer_deliveries_subscription_id_event_id_key"][3],
                         "UNIQUE (subscription_id, event_id)")
        self.assertEqual(constraints["consumer_deliveries"]
                         ["consumer_deliveries_subscription_id_fkey"][:3], ("f", "c", "f"))
        self.assertIn("REFERENCES consumer_subscriptions(id) ON DELETE CASCADE",
                      constraints["consumer_deliveries"]
                      ["consumer_deliveries_subscription_id_fkey"][3])
        for table, name, fragments in (
            ("app_event_streams", "app_event_streams_app_check",
             ("^[A-Za-z0-9._-]{1,128}$",)),
            ("app_event_streams", "app_event_streams_last_event_seq_check",
             ("last_event_seq >= 0",)),
            ("app_event_streams", "app_event_streams_check",
             ("trim_seq >= 0", "trim_seq <= last_event_seq")),
            ("app_event_streams", "app_event_streams_trimmed_at_check",
             ("trimmed_at IS NULL", "isfinite(trimmed_at)")),
            ("app_event_streams", "app_event_streams_updated_at_check",
             ("isfinite(updated_at)",)),
            ("durable_events", "durable_events_app_check",
             ("^[A-Za-z0-9._-]{1,128}$",)),
            ("durable_events", "durable_events_event_seq_check",
             ("event_seq IS NULL", "event_seq > 0")),
            ("durable_events", "durable_events_event_type_check",
             ("conversation.deleted.v1", "member.added.v1", "member.removed.v1",
              "message.created.v1", "message.redacted.v1")),
            ("durable_events", "durable_events_conversation_kind_check",
             ("'direct'", "'group'")),
            ("durable_events", "durable_events_seq_check", ("seq >= 0",)),
            ("durable_events", "durable_events_sender_check",
             ("sender IS NULL", "human|agent|service")),
            ("durable_events", "durable_events_check",
             ("reply_to_seq IS NULL", "reply_to_seq > 0", "reply_to_seq < seq")),
            ("durable_events", "durable_events_mentions_check",
             ("cardinality(mentions) <= 32", "array_position(mentions, NULL::text) IS NULL",
              "array_ndims(mentions)")),
            ("durable_events", "durable_events_created_at_check",
             ("isfinite(created_at)",)),
            ("durable_events", "durable_events_shape",
             ("message.created.v1", "message.redacted.v1", "member.added.v1",
              "member.removed.v1", "conversation.deleted.v1", "seq > 0",
              "message_id IS NOT NULL", "message_id IS NULL",
              "sender IS NOT NULL", "sender IS NULL",
              "cardinality(mentions) = 0", "reply_to_seq IS NULL",
              "conversation_kind = 'group'")),
            ("durable_event_targets", "durable_event_targets_app_check",
             ("^[A-Za-z0-9._-]{1,128}$",)),
            ("durable_event_targets", "durable_event_targets_principal_check",
             ("human|agent|service",)),
            ("consumer_subscriptions", "consumer_subscriptions_app_check",
             ("^[A-Za-z0-9._-]{1,128}$",)),
            ("consumer_subscriptions", "consumer_subscriptions_name_check",
             ("^[A-Za-z0-9._-]{1,128}$",)),
            ("consumer_subscriptions", "consumer_subscriptions_scope_kind_check",
             ("'member'", "'app'")),
            ("consumer_subscriptions", "consumer_subscriptions_event_types_check",
             ("cardinality(event_types) >= 1", "cardinality(event_types) <= 16",
              "array_position(event_types, NULL::text) IS NULL",
              "array_ndims(event_types)")),
            ("consumer_subscriptions", "consumer_subscriptions_start_mode_check",
             ("'head'", "'join_floor'")),
            ("consumer_subscriptions", "consumer_subscriptions_start_seq_check",
             ("start_seq >= 0",)),
            ("consumer_subscriptions", "consumer_subscriptions_check",
             ("created_head_seq >= start_seq",)),
            ("consumer_subscriptions", "consumer_subscriptions_check1",
             ("scan_seq >= start_seq",)),
            ("consumer_subscriptions", "consumer_subscriptions_check2",
             ("ack_seq >= start_seq", "ack_seq <= scan_seq")),
            ("consumer_subscriptions", "consumer_subscriptions_max_attempts_check",
             ("max_attempts >= 1", "max_attempts <= 20")),
            ("consumer_subscriptions", "consumer_subscriptions_default_visibility_ms_check",
             ("default_visibility_ms >= 1000", "default_visibility_ms <= 300000")),
            ("consumer_subscriptions", "consumer_subscriptions_created_at_check",
             ("isfinite(created_at)",)),
            ("consumer_subscriptions", "consumer_subscriptions_updated_at_check",
             ("isfinite(updated_at)",)),
            ("consumer_subscriptions", "consumer_subscriptions_scope_principal",
             ("scope_kind = 'member'", "principal IS NOT NULL",
              "^agent:[A-Za-z0-9._-]{1,128}$", "scope_kind = 'app'", "principal IS NULL")),
            ("consumer_deliveries", "consumer_deliveries_app_check",
             ("^[A-Za-z0-9._-]{1,128}$",)),
            ("consumer_deliveries", "consumer_deliveries_event_seq_check", ("event_seq > 0",)),
            ("consumer_deliveries", "consumer_deliveries_event_type_check",
             ("conversation.deleted.v1", "member.added.v1", "member.removed.v1",
              "message.created.v1", "message.redacted.v1")),
            ("consumer_deliveries", "consumer_deliveries_conversation_kind_check",
             ("'direct'", "'group'")),
            ("consumer_deliveries", "consumer_deliveries_seq_check", ("seq >= 0",)),
            ("consumer_deliveries", "consumer_deliveries_sender_check",
             ("sender IS NULL", "human|agent|service")),
            ("consumer_deliveries", "consumer_deliveries_check",
             ("reply_to_seq IS NULL", "reply_to_seq > 0", "reply_to_seq < seq")),
            ("consumer_deliveries", "consumer_deliveries_mentions_check",
             ("cardinality(mentions) <= 32", "array_position(mentions, NULL::text) IS NULL",
              "array_ndims(mentions)")),
            ("consumer_deliveries", "consumer_deliveries_event_created_at_check",
             ("isfinite(event_created_at)",)),
            ("consumer_deliveries", "consumer_deliveries_state_check",
             ("'pending'", "'leased'", "'acked'", "'quarantined'", "'revoked'", "'deleted'")),
            ("consumer_deliveries", "consumer_deliveries_attempt_count_check",
             ("attempt_count >= 0",)),
            ("consumer_deliveries", "consumer_deliveries_requeue_count_check",
             ("requeue_count >= 0",)),
            ("consumer_deliveries", "consumer_deliveries_next_attempt_at_check",
             ("next_attempt_at IS NULL", "isfinite(next_attempt_at)")),
            ("consumer_deliveries", "consumer_deliveries_leased_until_check",
             ("leased_until IS NULL", "isfinite(leased_until)")),
            ("consumer_deliveries", "consumer_deliveries_last_error_code_check",
             ("^[a-z0-9_.-]{1,64}$",)),
            ("consumer_deliveries", "consumer_deliveries_created_at_check",
             ("isfinite(created_at)",)),
            ("consumer_deliveries", "consumer_deliveries_updated_at_check",
             ("isfinite(updated_at)",)),
            ("consumer_deliveries", "consumer_deliveries_terminal_at_check",
             ("terminal_at IS NULL", "isfinite(terminal_at)")),
            ("consumer_deliveries", "consumer_deliveries_state_machine",
             ("state = 'pending'::text", "state = 'leased'::text", "state = 'acked'::text",
              "state = ANY (ARRAY['quarantined'::text, 'revoked'::text, 'deleted'::text])",
              "next_attempt_at IS NOT NULL", "next_attempt_at IS NULL",
              "lease_token IS NOT NULL", "lease_token IS NULL",
              "leased_until IS NOT NULL", "leased_until IS NULL",
              "acked_lease_token IS NULL", "acked_lease_token IS NOT NULL",
              "terminal_at IS NULL", "terminal_at IS NOT NULL", "attempt_count > 0")),
        ):
            with self.subTest(constraint=name):
                kind, _, _, definition = constraints[table][name]
                self.assertEqual(kind, "c")
                for fragment in fragments:
                    self.assertIn(fragment, definition)

        indexes = dict(line.split("|", 1) for line in rows(
            "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname='public';"))
        for name, definition in (
            ("outbox_unpublished_claim",
             "CREATE INDEX outbox_unpublished_claim ON public.outbox USING btree "
             "(app, next_attempt_at, created_at, id) WHERE (published_at IS NULL)"),
            ("outbox_unpublished_age",
             "CREATE INDEX outbox_unpublished_age ON public.outbox USING btree "
             "(app, created_at) WHERE (published_at IS NULL)"),
            ("outbox_active_leases",
             "CREATE INDEX outbox_active_leases ON public.outbox USING btree "
             "(app, leased_until) WHERE ((published_at IS NULL) AND (lease_token IS NOT NULL))"),
            ("members_group_manager_lookup",
             "CREATE INDEX members_group_manager_lookup ON public.members USING btree "
             "(app, conversation, principal) WHERE (role = 'manager'::text)"),
            ("members_principal_inbox",
             "CREATE INDEX members_principal_inbox ON public.members USING btree (app, principal, conversation)"),
            ("invitations_conversation_lookup",
             "CREATE INDEX invitations_conversation_lookup ON public.invitations USING btree (app, conversation)"),
            ("messages_reply_to_lookup",
             "CREATE INDEX messages_reply_to_lookup ON public.messages USING btree "
             "(app, conversation, reply_to_seq) WHERE (reply_to_seq IS NOT NULL)"),
        ):
            with self.subTest(index=name):
                self.assertEqual(indexes.get(name), definition)
        for name, definition in (
            ("durable_events_app_seq",
             "CREATE UNIQUE INDEX durable_events_app_seq ON public.durable_events USING btree "
             "(app, event_seq) WHERE (event_seq IS NOT NULL)"),
            ("durable_events_unsequenced",
             "CREATE INDEX durable_events_unsequenced ON public.durable_events USING btree "
             "(app, insert_order) WHERE (event_seq IS NULL)"),
            ("durable_events_room_stream",
             "CREATE INDEX durable_events_room_stream ON public.durable_events USING btree "
             "(app, conversation, event_seq) WHERE ((event_seq IS NOT NULL) AND "
             "(event_type = ANY (ARRAY['message.created.v1'::text, 'message.redacted.v1'::text])))"),
            ("durable_events_retention",
             "CREATE INDEX durable_events_retention ON public.durable_events USING btree "
             "(app, created_at, event_seq) WHERE (event_seq IS NOT NULL)"),
            ("durable_event_targets_principal",
             "CREATE INDEX durable_event_targets_principal ON public.durable_event_targets "
             "USING btree (app, principal, insert_order)"),
            ("consumer_subscriptions_member_unique",
             "CREATE UNIQUE INDEX consumer_subscriptions_member_unique ON public.consumer_subscriptions "
             "USING btree (app, principal) WHERE (scope_kind = 'member'::text)"),
            ("consumer_subscriptions_app_unique",
             "CREATE UNIQUE INDEX consumer_subscriptions_app_unique ON public.consumer_subscriptions "
             "USING btree (app, name) WHERE (scope_kind = 'app'::text)"),
            ("consumer_deliveries_one_active_lease",
             "CREATE UNIQUE INDEX consumer_deliveries_one_active_lease ON public.consumer_deliveries "
             "USING btree (subscription_id, conversation) WHERE (state = 'leased'::text)"),
            ("consumer_deliveries_fifo_head",
             "CREATE INDEX consumer_deliveries_fifo_head ON public.consumer_deliveries USING btree "
             "(subscription_id, conversation, event_seq) WHERE "
             "(state = ANY (ARRAY['pending'::text, 'leased'::text]))"),
            ("consumer_deliveries_active_leases",
             "CREATE INDEX consumer_deliveries_active_leases ON public.consumer_deliveries USING btree "
             "(subscription_id, leased_until) WHERE (state = 'leased'::text)"),
            ("consumer_deliveries_quarantine_page",
             "CREATE INDEX consumer_deliveries_quarantine_page ON public.consumer_deliveries USING btree "
             "(subscription_id, terminal_at DESC, event_seq DESC) WHERE (state = 'quarantined'::text)"),
            ("consumer_deliveries_terminal_sweep",
             "CREATE INDEX consumer_deliveries_terminal_sweep ON public.consumer_deliveries USING btree "
             "(app, terminal_at) WHERE (state = ANY "
             "(ARRAY['acked'::text, 'quarantined'::text, 'revoked'::text, 'deleted'::text]))"),
            ("consumer_deliveries_app_stats",
             "CREATE INDEX consumer_deliveries_app_stats ON public.consumer_deliveries USING btree "
             "(app, state) WHERE (state = ANY "
             "(ARRAY['pending'::text, 'leased'::text, 'quarantined'::text]))"),
        ):
            with self.subTest(v6_index=name):
                self.assertEqual(indexes.get(name), definition)

        # HOT-update invariant: no index may mention the columns every send and
        # read receipt rewrites, as key, expression or predicate.
        def indexes_mentioning(table, column):
            return rows(rf"""
                SELECT pg_get_indexdef(indexrelid) FROM pg_index
                WHERE indrelid='public.{table}'::regclass AND pg_get_indexdef(indexrelid) ~ '\m{column}\M';
            """)

        self.assertEqual(indexes_mentioning("members", "read_seq"), [])
        self.assertEqual(indexes_mentioning("conversations", "last_activity_at"), [])
        self.assertTrue(indexes_mentioning("members", "principal"))  # the probe can match

    @staticmethod
    def legacy_rows(database):
        """Rows as a pre-v5 schema knew them, with later columns projected away."""
        added = {
            "conversations": ("created_at", "provision_creator", "client_key", "provision_hash",
                              "last_activity_at"),
            "members": ("read_seq", "joined_at", "joined_seq"),
            "messages": ("created_at", "redacted_at", "reply_to_seq", "mentions", "metadata", "send_hash"),
            "outbox": ("attempt_count", "next_attempt_at", "leased_until", "lease_token"),
        }
        # Split on newlines only: jsonb leaves U+2028 in message bodies unescaped.
        return {
            table: [
                json.loads(row) for row in sql(
                    f"SELECT to_jsonb(t) - ARRAY[{','.join(repr(name) for name in added[table])}] "
                    f"FROM {table} AS t ORDER BY {order};", database=database,
                ).split("\n") if row
            ]
            for table, order in (
                ("conversations", "app,id"), ("members", "app,conversation,principal"),
                ("messages", "app,conversation,seq"), ("outbox", "app,conversation,seq"),
            )
        }

    def test_startup_compatibility_gate(self):
        try:
            sql("INSERT INTO schema_versions(version) VALUES (999)")
            for service in ("api", "worker"):
                with self.subTest(service=service):
                    res = subprocess.run(
                        COMPOSE + ["run", "--rm", "--no-deps", "-T", service],
                        capture_output=True, text=True, timeout=30,
                    )
                    self.assertNotEqual(res.returncode, 0)
                    entries = parse_json_logs(res.stderr)
                    self.assertTrue(
                        any(
                            entry.get("reason") == "database compatibility check failed"
                            and entry.get("category") == "unsupported_schema"
                            and entry.get("migration_version") == 999
                            for entry in entries
                        ),
                        f"expected unsupported_schema migration_version=999 log from {service} "
                        f"in stderr, got: {res.stderr}",
                    )
        finally:
            sql("DELETE FROM schema_versions WHERE version = 999")

        bad_dsn = "postgres://messaging:invalid@127.0.0.1:1/messaging?sslmode=disable&connect_timeout=1"
        res = subprocess.run(
            COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", f"DATABASE_URL={bad_dsn}", "api"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertNotEqual(res.returncode, 0)
        entries = parse_json_logs(res.stderr)
        self.assertTrue(
            any(entry.get("reason") == "database compatibility check failed" for entry in entries),
            f"expected database compatibility check failed log in stderr, got: {res.stderr}",
        )
        combined = res.stdout + "\n" + res.stderr
        for forbidden in ("invalid", bad_dsn, "postgres://", "127.0.0.1:1"):
            self.assertNotIn(forbidden, combined)

    def test_readiness_and_liveness_with_incompatible_schema(self):
        try:
            sql("INSERT INTO schema_versions(version) VALUES (999)")
            with urlopen(self.base + "/healthz", timeout=2) as response:
                self.assertEqual(response.status, 200)
            with self.assertRaises(HTTPError) as unready:
                urlopen(self.base + "/readyz", timeout=2)
            with unready.exception as response:
                self.assertEqual(response.code, 503)
        finally:
            sql("DELETE FROM schema_versions WHERE version = 999")
        with urlopen(self.base + "/readyz", timeout=2) as response:
            self.assertEqual(response.status, 200)

    def test_outbox_rollback_and_restart(self):
        room = uuid.UUID(self.room)
        sql(f"ALTER TABLE outbox ADD CONSTRAINT test_reject CHECK(conversation <> '{room}')")
        try:
            self.denied(503, self.alice.send, self.room, "retry", "recover")
            self.assertEqual([], self.alice.history(self.room))
        finally:
            sql("ALTER TABLE outbox DROP CONSTRAINT test_reject")
        m = self.alice.send(self.room, "retry", "recover")
        self.assertEqual(m["seq"], 1)
        subprocess.run(COMPOSE + ["restart", "api"], check=True, timeout=30)
        # Docker may assign a new ephemeral host port on restart.
        port = subprocess.check_output(COMPOSE + ["port", "api", "8090"], text=True, timeout=10).strip().rsplit(":", 1)[1]
        MessagingTests.base = self.alice.base = "http://127.0.0.1:" + port
        ready(self.alice.base)
        self.assertEqual([m], self.alice.history(self.room))
        self.assertEqual(m, self.alice.send(self.room, "retry", "recover"))


class PostgresMessagingTests(MessagingTests):
    def wait_until(self, description, predicate, timeout=20):
        deadline = monotonic() + timeout
        value = None
        while True:
            value = predicate()
            if value:
                return value
            if monotonic() >= deadline:
                self.fail(f"{description} did not occur within {timeout}s (last value: {value!r})")
            sleep(.05)

    def outbox_row(self, app, room, seq=1):
        room = room if isinstance(room, uuid.UUID) else uuid.UUID(room)
        row = sql(f"""
            SELECT id, published_at IS NOT NULL, coalesce(published_at::text, ''),
                   attempt_count, lease_token IS NOT NULL, leased_until IS NOT NULL,
                   next_attempt_at IS NOT NULL
            FROM outbox WHERE app='{app}' AND conversation='{room}' AND seq={seq};
        """).split("|")
        self.assertEqual(len(row), 7, row)
        return {
            "id": row[0], "published": row[1] == "t", "published_at": row[2],
            "attempts": int(row[3]), "leased": row[4] == "t", "has_leased_until": row[5] == "t",
            "has_next_attempt": row[6] == "t",
        }

    def wait_outbox(self, app, room, predicate, timeout=20, description="outbox condition", seq=1):
        def probe():
            row = self.outbox_row(app, room, seq)
            return row if predicate(row) else None
        return self.wait_until(description, probe, timeout)

    def wait_metrics(self, base, predicate, timeout=20, description="worker metrics condition"):
        def probe():
            status, _, metrics = parse_metrics(base)
            return metrics if status == 200 and predicate(metrics) else None
        return self.wait_until(description, probe, timeout)

    def wait_redis_healthy(self, timeout=60):
        def probe():
            container = subprocess.check_output(
                COMPOSE + ["ps", "--status", "running", "--quiet", "redis"], text=True, timeout=10,
            ).strip()
            if not container:
                return None
            state = subprocess.check_output(
                ["docker", "inspect", "--format", "{{.State.Health.Status}}", container],
                text=True, timeout=10,
            ).strip()
            return state == "healthy"
        self.wait_until("redis health", probe, timeout)

    def roles(self, room, app="demo"):
        rows = sql(f"""
            SELECT principal,role FROM members WHERE app='{app}' AND conversation='{uuid.UUID(room)}'
            ORDER BY principal;
        """).splitlines()
        return dict(row.split("|") for row in rows)

    def response(self, actor, room, endpoint, data=None, method="POST"):
        # Keep the actual status for the race assertions. The SDK unwraps successful responses.
        body = None if data is None else json.dumps(data).encode()
        return self.http_response(actor, method, actor.path(room) + "/" + endpoint, body)

    @contextmanager
    def transaction_gate(self, lock_sql, statement_timeout="4s", idle_timeout="12s"):
        with subprocess.Popen(PSQL, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as controller:
            try:
                controller.stdin.write(f"""
                    BEGIN;
                    SET LOCAL statement_timeout = '{statement_timeout}';
                    SET LOCAL idle_in_transaction_session_timeout = '{idle_timeout}';
                    DO $$ BEGIN {lock_sql}; END $$;
                    SELECT 'LOCKED:' || pg_backend_pid();
                """)
                controller.stdin.flush()
                self.assertTrue(select([controller.stdout], [], [], 5)[0], "advisory gate did not arm")
                marker = controller.stdout.readline().strip()
                self.assertRegex(marker, r"^LOCKED:[0-9]+$")
                yield int(marker.partition(":")[2])
            finally:
                try:
                    controller.communicate("ROLLBACK;\n", timeout=5)
                except subprocess.TimeoutExpired:
                    controller.kill()
                    controller.communicate()
                    raise
                self.assertEqual(controller.returncode, 0)

    def advisory_gate(self, idle_timeout="12s"):
        return self.transaction_gate(
            f"PERFORM pg_advisory_xact_lock({ADVISORY_GATE})", idle_timeout=idle_timeout,
        )

    def waiting_backend(self, blocker, request, wait_predicate, description):
        deadline = monotonic() + 4
        while True:
            pids = sql(f"""
                SELECT pid FROM pg_stat_activity
                WHERE datname=current_database() AND usename='messaging' AND state='active'
                  AND wait_event_type='Lock' AND {blocker}=ANY(pg_blocking_pids(pid))
                  AND ({wait_predicate});
            """, timeout=2).splitlines()
            if pids:
                self.assertEqual(len(pids), 1, description)
                self.assertFalse(request.done(), description)
                return int(pids[0])
            if request.done():
                self.fail(f"{description}: request completed with {request.result()}")
            self.assertLess(monotonic(), deadline, description)
            sleep(.04)

    def wait_at_gate(self, controller, request):
        return self.waiting_backend(
            controller, request, "wait_event='advisory' AND backend_xmin IS NOT NULL",
            "first HTTP backend did not reach the advisory gate with an active snapshot",
        )

    @contextmanager
    def write_gate(self, table, operation, condition, after_lock=""):
        row = "OLD" if operation == "DELETE" else "NEW"
        sql(f"""
            BEGIN;
            CREATE FUNCTION test_gate_write() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock({ADVISORY_GATE});
                {after_lock}
                RETURN {row};
            END $$;
            CREATE TRIGGER test_gate_write BEFORE {operation} ON {table}
            FOR EACH ROW WHEN ({condition})
            EXECUTE FUNCTION test_gate_write();
            COMMIT;
        """)
        try:
            yield
        finally:
            sql(f"DROP TRIGGER IF EXISTS test_gate_write ON {table}; DROP FUNCTION IF EXISTS test_gate_write();")

    def ordered_writes(self, room, table, operation, first, second):
        # Pause the first request inside its write statement, after its conversation lock.
        row = "OLD" if operation == "DELETE" else "NEW"
        condition = f"{row}.app='demo' AND {row}.conversation='{uuid.UUID(room)}'"
        with self.write_gate(table, operation, condition):
            return self.ordered_requests(self.advisory_gate(), first, second)

    def ordered_requests(self, gate, first, second, first_wait=None, second_wait=CONVERSATION_LOCK_WAIT):
        # Release the gate before the pool waits for either request, including on failure.
        with ThreadPoolExecutor(max_workers=2) as pool:
            with gate as controller:
                first_request = pool.submit(first)
                if first_wait is None:
                    first_backend = self.wait_at_gate(controller, first_request)
                else:
                    first_backend = self.waiting_backend(
                        controller, first_request, first_wait, "first HTTP backend did not reach its test lock",
                    )
                second_request = pool.submit(second)
                self.waiting_backend(
                    first_backend, second_request, second_wait,
                    "second HTTP backend did not wait for the first HTTP backend",
                )
                self.assertFalse(first_request.done())
            return first_request.result(timeout=5), second_request.result(timeout=5)


class GroupLifecycle(PostgresMessagingTests):
    def setUp(self):
        self.provisioner = self.signed_client("service", "adapter", "provision")
        self.manager = self.signed_client("service", "management", "members:write send history")
        self.alice = self.signed_client("human", "a", "join leave send history members:write")
        self.bob = self.signed_client("human", "b", "join leave send history")
        self.alice_ref = dict(kind="human", sub="a")
        self.bob_ref = dict(kind="human", sub="b")
        self.alice_manager = dict(self.alice_ref, role="manager")
        self.bob_manager = dict(self.bob_ref, role="manager")

    def group(self, *members, admission="managed"):
        return self.provisioner.provision("group", list(members), admission=admission)

    def assert_stream(self, room, messages, keys):
        room = uuid.UUID(room)
        self.assertEqual(len(messages), len(keys))
        expected = [dict(message, client_key=key) for message, key in zip(messages, keys)]
        count, stored, outbox, finite = sql(f"""
            SELECT last_seq FROM conversations WHERE app='demo' AND id='{room}';
            SELECT COALESCE(json_agg(row_to_json(m) ORDER BY seq), '[]') FROM (
                SELECT id,seq,sender,client_key,body AS text,{sql_timestamp('created_at')} AS created_at
                FROM messages
                WHERE app='demo' AND conversation='{room}'
            ) m;
            SELECT COALESCE(json_agg(json_build_array(seq,event_type) ORDER BY seq), '[]')
            FROM outbox WHERE app='demo' AND conversation='{room}';
            SELECT COALESCE(bool_and(published_at IS NULL OR isfinite(published_at)), true)
            FROM outbox WHERE app='demo' AND conversation='{room}';
        """).splitlines()
        self.assertEqual(int(count), len(messages))
        self.assertEqual(json.loads(stored), expected)
        # The live worker publishes demo hints concurrently. Exact published_at
        # transitions are asserted by OutboxWorker against isolated per-test apps.
        self.assertEqual(
            json.loads(outbox), [[seq, "message.created.v1"] for seq in range(1, len(messages) + 1)],
        )
        self.assertEqual(finite, "t")

    def revoke(self, room, operation):
        if operation == "leave":
            return self.response(self.alice, room, "leave")
        return self.response(self.manager, room, "members/remove", self.alice_ref)

    def test_revocation_first_blocks_send(self):
        for operation in ("leave", "remove"):
            with self.subTest(operation=operation):
                room = self.group(self.alice_ref, self.bob_ref)
                first, second = self.ordered_writes(
                    room, "members", "DELETE", lambda: self.revoke(room, operation),
                    lambda: self.response(self.alice, room, "messages",
                                          dict(client_key="race", text="must not commit")),
                )
                self.assertEqual(first, (204, None))
                self.assertEqual(second, (404, {"error": "unavailable"}))
                self.assertEqual(self.roles(room), {"human:b": "member"})
                self.assert_stream(room, [], [])

    def test_send_first_commits_before_revocation(self):
        for operation in ("leave", "remove"):
            with self.subTest(operation=operation):
                room = self.group(self.alice_ref, self.bob_ref)
                (status, sent), revoked = self.ordered_writes(
                    room, "messages", "INSERT",
                    lambda: self.response(self.alice, room, "messages",
                                          dict(client_key="race", text="committed before revocation")),
                    lambda: self.revoke(room, operation),
                )
                self.assertEqual(status, 200)
                self.assertEqual(sent["seq"], 1)
                self.assertEqual(sent["sender"], "human:a")
                self.assertEqual(sent["text"], "committed before revocation")
                self.assertEqual(revoked, (204, None))
                self.denied(404, self.alice.send, room, "later", "rejected", code="unavailable")
                self.assertEqual(self.roles(room), {"human:b": "member"})
                self.assert_stream(room, [sent], ["race"])

    def test_removed_sender_replay_and_open_rejoin(self):
        room = self.group(self.alice_manager, self.bob_manager, admission="open")
        before = self.alice.send(room, "k-pre", "before")
        self.assertEqual(before["seq"], 1)
        self.assertEqual(self.revoke(room, "remove"), (204, None))
        for text in ("before", "changed"):
            self.denied(404, self.alice.send, room, "k-pre", text, code="unavailable")
        self.denied(404, self.alice.history, room, code="unavailable")
        middle = self.bob.send(room, "k-mid", "while away")
        self.assertEqual(middle["seq"], 2)
        self.assertEqual(self.response(self.alice, room, "join"), (204, None))
        self.assertEqual(self.roles(room), {"human:a": "member", "human:b": "manager"})
        self.assertEqual(self.alice.history(room, after=1), [middle])
        self.assertEqual(self.alice.history(room, after=0), [before, middle])
        self.assertEqual(self.alice.send(room, "k-pre", "before"), before)
        self.denied(409, self.alice.send, room, "k-pre", "changed", code="key_conflict")
        self.assert_stream(room, [before, middle], ["k-pre", "k-mid"])
        after = self.alice.send(room, "k-post", "after")
        self.assertEqual(after["seq"], 3)
        self.assert_stream(room, [before, middle, after], ["k-pre", "k-mid", "k-post"])

    def test_concurrent_last_manager(self):
        for first, second, trigger in (
            ("leave", "leave", "DELETE"),
            ("remove", "remove", "DELETE"),
            ("demote", "leave", "UPDATE"),
            ("leave", "demote", "DELETE"),
        ):
            with self.subTest(first=first, second=second):
                room = self.group(self.alice_manager, self.bob_manager, dict(kind="human", sub="c"))

                def first_request():
                    if first == "demote":
                        return self.response(self.manager, room, "members/role",
                                             dict(self.alice_ref, role="member"))
                    return self.revoke(room, first)

                def second_request():
                    if second == "leave":
                        return self.response(self.bob, room, "leave")
                    if second == "demote":
                        return self.response(self.manager, room, "members/role",
                                             dict(self.bob_ref, role="member"))
                    return self.response(self.manager, room, "members/remove", self.bob_ref)

                self.assertEqual(
                    self.ordered_writes(room, "members", trigger, first_request, second_request),
                    ((204, None), (409, {"error": "last_manager"})),
                )
                roles = {"human:b": "manager", "human:c": "member"}
                if first == "demote":
                    roles["human:a"] = "member"
                self.assertEqual(self.roles(room), roles)

    def test_open_join_and_remove_orderings(self):
        for first in ("remove", "join"):
            with self.subTest(first=first):
                members = (self.alice_ref, self.bob_ref) if first == "remove" else (self.bob_ref,)
                room = self.group(*members, admission="open")

                def join():
                    return self.response(self.alice, room, "join")

                def remove():
                    return self.revoke(room, "remove")

                if first == "remove":
                    replies = self.ordered_writes(room, "members", "DELETE", remove, join)
                    self.assertEqual(self.roles(room), {"human:a": "member", "human:b": "member"})
                    self.assertEqual(self.alice.history(room), [])
                else:
                    replies = self.ordered_writes(room, "members", "INSERT", join, remove)
                    self.assertEqual(self.roles(room), {"human:b": "member"})
                    self.denied(404, self.alice.history, room, code="unavailable")
                self.assertEqual(replies, ((204, None), (204, None)))

    def test_in_flight_history_keeps_its_snapshot(self):
        room = self.group(self.alice_ref, self.bob_ref)
        before = self.alice.send(room, "before-removal", "visible")
        self.assertEqual(before["seq"], 1)
        # Gate the membership read inside the statement snapshot. Claiming a second lock
        # makes the gate skip other transactions, including the DELETE that reads this row.
        sql(f"""
            BEGIN;
            CREATE FUNCTION test_gate_history() RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
            BEGIN
                IF pg_try_advisory_xact_lock({SNAPSHOT_CLAIM}) THEN
                    PERFORM pg_advisory_xact_lock({ADVISORY_GATE});
                END IF;
                RETURN true;
            END $$;
            CREATE POLICY test_history_default ON members FOR ALL USING (true);
            CREATE POLICY test_history_snapshot ON members AS RESTRICTIVE FOR SELECT USING (
                CASE WHEN app='demo' AND conversation='{uuid.UUID(room)}' AND principal='human:a'
                     THEN test_gate_history() ELSE true END
            );
            ALTER TABLE members ENABLE ROW LEVEL SECURITY;
            ALTER TABLE members FORCE ROW LEVEL SECURITY;
            COMMIT;
        """)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                with self.advisory_gate() as controller:
                    history = pool.submit(self.response, self.alice, room, "messages", method="GET")
                    self.wait_at_gate(controller, history)
                    self.assertEqual(self.revoke(room, "remove"), (204, None))
                    after = self.bob.send(room, "post-remove", "secret-after")
                    self.assertEqual(after["seq"], 2)
                    self.assertFalse(history.done())
                self.assertEqual(history.result(timeout=5), (200, {"messages": [before], "last_seq": 1}))
            self.denied(404, self.alice.history, room, code="unavailable")
            self.assertEqual(self.bob.history(room), [before, after])
        finally:
            sql("""
                ALTER TABLE members NO FORCE ROW LEVEL SECURITY;
                ALTER TABLE members DISABLE ROW LEVEL SECURITY;
                DROP POLICY IF EXISTS test_history_snapshot ON members;
                DROP POLICY IF EXISTS test_history_default ON members;
                DROP FUNCTION IF EXISTS test_gate_history();
            """)

    def test_legacy_zero_manager_lifecycle_and_bootstrap(self):
        room = self.group(self.alice_ref, self.bob_ref, admission="open")
        self.assertEqual(self.roles(room), {"human:a": "member", "human:b": "member"})
        before = self.alice.send(room, "legacy", "retained message")
        self.assertIsNone(self.bob.leave(room))
        self.assertIsNone(self.manager.remove_member(room, **self.alice_ref))
        self.assertEqual(self.roles(room), {})
        self.assertIsNone(self.alice.join(room))
        self.assertIsNone(self.bob.join(room))
        self.assertEqual(self.alice.history(room), [before])
        self.assertEqual(self.alice.send(room, "legacy", "retained message"), before)
        self.assert_stream(room, [before], ["legacy"])

        self.assertIsNone(self.manager.set_member_role(room, **self.alice_ref, role="manager"))
        self.denied(409, self.alice.leave, room, code="last_manager")
        self.denied(409, self.manager.remove_member, room, **self.alice_ref, code="last_manager")
        self.denied(409, self.manager.set_member_role, room, **self.alice_ref, role="member", code="last_manager")
        self.assertEqual(self.roles(room), {"human:a": "manager", "human:b": "member"})

    def test_last_manager_with_other_members(self):
        for action in ("demote", "leave", "remove"):
            with self.subTest(action=action):
                room = self.group(self.alice_manager, self.bob_ref)
                if action == "demote":
                    def change():
                        return self.manager.set_member_role(room, **self.alice_ref, role="member")
                elif action == "leave":
                    def change():
                        return self.alice.leave(room)
                else:
                    def change():
                        return self.manager.remove_member(room, **self.alice_ref)

                self.denied(409, change, code="last_manager")
                self.assertEqual(self.roles(room), {"human:a": "manager", "human:b": "member"})
                self.assertIsNone(self.manager.set_member_role(room, **self.bob_ref, role="manager"))
                self.assertIsNone(change())
                expected = {"human:b": "manager"}
                if action == "demote":
                    expected["human:a"] = "member"
                self.assertEqual(self.roles(room), expected)

    def test_sole_occupant_can_leave_or_be_removed(self):
        for operation in ("leave", "remove"):
            with self.subTest(operation=operation):
                room = self.group(self.alice_manager)
                self.denied(409, self.manager.set_member_role, room,
                            **self.alice_ref, role="member", code="last_manager")
                self.assertEqual(self.roles(room), {"human:a": "manager"})
                self.assertEqual(self.revoke(room, operation), (204, None))
                self.assertEqual(self.roles(room), {})

    def test_scope_and_kind_requirements(self):
        room = self.group(self.alice_manager, self.bob_ref, dict(kind="agent", sub="a"))
        for kind, sub, scope in (
            ("human", "b", "members:write"), ("agent", "a", "members:write"),
            ("human", "a", "members:write"), ("service", "adapter", "provision"),
            ("service", "management", "send history"), ("service", "unscoped", ""),
        ):
            with self.subTest(kind=kind, sub=sub, scope=scope):
                actor = self.signed_client(kind, sub, scope)
                self.denied(403, actor.remove_member, room, **self.bob_ref, code="scope_denied")
                self.denied(403, actor.set_member_role, room, **self.bob_ref, role="manager", code="scope_denied")
        no_leave = self.signed_client("human", "a", "send history join")
        self.denied(403, no_leave.leave, room, code="scope_denied")
        self.assertEqual(self.roles(room), {"human:a": "manager", "human:b": "member", "agent:a": "member"})

        # The service successfully manages the room, then tries read/write with valid scopes.
        self.assertIsNone(self.manager.set_member_role(room, **self.bob_ref, role="manager"))
        self.denied(404, self.manager.history, room, code="unavailable")
        self.denied(404, self.manager.send, room, "management", "no membership", code="unavailable")
        self.assert_stream(room, [], [])

    def test_invalid_lifecycle_requests_and_direct_immutability(self):
        room = self.group(self.alice_ref, self.bob_ref)
        for body in ({}, self.alice_ref):
            self.assertEqual(self.response(self.alice, room, "leave", body), (400, {"error": "invalid_request"}))
        self.denied(
            400, self.provisioner.provision, "group", [self.alice_ref, self.alice_manager], code="invalid_request",
        )
        self.assertEqual(self.roles(room), {"human:a": "member", "human:b": "member"})
        pair = [self.alice_ref, self.bob_ref]
        direct = self.provisioner.provision("direct", pair)
        for role in ("member", "manager"):
            self.denied(400, self.provisioner.provision, "direct",
                        [dict(self.alice_ref, role=role), self.bob_ref], code="invalid_request")
        for actor in (self.alice, self.bob):
            self.denied(404, actor.leave, direct, code="unavailable")
        self.denied(404, self.manager.remove_member, direct, **self.alice_ref, code="unavailable")
        self.denied(404, self.manager.set_member_role, direct,
                    **self.alice_ref, role="manager", code="unavailable")
        self.assertEqual(self.roles(direct), {"human:a": "member", "human:b": "member"})
        self.assertEqual(self.provisioner.provision("direct", pair[::-1]), direct)

    def test_hidden_resources_and_idempotent_management(self):
        room = self.group(self.alice_ref, self.bob_ref)
        direct = self.provisioner.provision("direct", [self.alice_ref, self.bob_ref])
        cross_app, missing = str(uuid.uuid4()), str(uuid.uuid4())
        outsider = self.signed_client("human", "other", "leave")
        target = dict(kind="human", sub="other")
        sql(f"""
            INSERT INTO conversations(app,id,kind,visibility,admission)
            VALUES ('other','{cross_app}','group','private','managed');
            INSERT INTO members(app,conversation,principal) VALUES ('other','{cross_app}','human:other');
        """)
        for hidden in (room, direct, cross_app, missing):
            self.denied(404, outsider.leave, hidden, code="unavailable")
        for hidden in (direct, cross_app, missing):
            self.denied(404, self.manager.remove_member, hidden, **target, code="unavailable")
            self.denied(404, self.manager.set_member_role, hidden, **target, role="manager", code="unavailable")

        self.assertIsNone(self.alice.leave(room))
        self.denied(404, self.alice.leave, room, code="unavailable")
        for _ in range(2):
            self.assertIsNone(self.manager.remove_member(room, **self.alice_ref))
            self.assertIsNone(self.manager.set_member_role(room, **self.bob_ref, role="member"))
        self.denied(404, self.manager.set_member_role, room, **self.alice_ref, role="manager", code="unavailable")
        self.assertEqual(self.roles(room), {"human:b": "member"})
        self.assertEqual(self.roles(cross_app, app="other"), {"human:other": "member"})

    def test_typed_principals_and_dot_subjects(self):
        fixed = {"human:a": "manager", "service:a": "member"}
        targets = [dict(kind="agent", sub="a"), dict(kind="human", sub="."), dict(kind="human", sub="..")]
        room = self.group(self.alice_manager, dict(kind="service", sub="a"), *targets)
        expected = {**fixed, "agent:a": "member", "human:.": "member", "human:..": "member"}
        for target in targets:
            with self.subTest(target=target):
                principal = target["kind"] + ":" + target["sub"]
                self.assertIsNone(self.manager.set_member_role(room, **target, role="manager"))
                expected[principal] = "manager"
                self.assertEqual(self.roles(room), expected)
                self.assertIsNone(self.manager.remove_member(room, **target))
                del expected[principal]
                self.assertEqual(self.roles(room), expected)

    def test_cross_app_colliding_uuid(self):
        room = self.group(self.alice_manager, self.bob_ref)
        room_id = uuid.UUID(room)
        sql(f"""
            INSERT INTO conversations(app,id,kind,visibility,admission)
            VALUES ('other','{room_id}','group','private','managed');
            INSERT INTO members(app,conversation,principal,role) VALUES
                ('other','{room_id}','human:a','manager'), ('other','{room_id}','human:b','manager');
        """)
        other = {"human:a": "manager", "human:b": "manager"}
        self.denied(409, self.alice.leave, room, code="last_manager")
        self.denied(409, self.manager.remove_member, room, **self.alice_ref, code="last_manager")
        self.denied(409, self.manager.set_member_role, room, **self.alice_ref, role="member", code="last_manager")
        self.assertEqual(self.roles(room), {"human:a": "manager", "human:b": "member"})
        self.assertEqual(self.roles(room, app="other"), other)

        self.assertIsNone(self.manager.set_member_role(room, **self.bob_ref, role="manager"))
        self.assertIsNone(self.manager.set_member_role(room, **self.alice_ref, role="member"))
        self.assertEqual(self.roles(room), {"human:a": "member", "human:b": "manager"})
        self.assertEqual(self.roles(room, app="other"), other)
        self.assertIsNone(self.manager.remove_member(room, **self.alice_ref))
        self.assertEqual(self.roles(room), {"human:b": "manager"})
        self.assertEqual(self.roles(room, app="other"), other)


class ProvisioningAndDiscovery(PostgresMessagingTests):
    provision_path = "/v1/conversations"
    discover_path = "/v1/discover/conversations"

    def setUp(self):
        self.provisioner = self.signed_client("service", "adapter", "provision")
        self.seed = [dict(kind="human", sub="keyed-a"), dict(kind="agent", sub="keyed-b", role="manager")]

    def create(self, body, actor=None):
        return self.http_response(actor or self.provisioner, "POST", self.provision_path, json.dumps(body).encode())

    def group_input(self, **overrides):
        return dict(dict(kind="group", visibility="private", admission="open", members=self.seed), **overrides)

    def test_keyed_provision_replay_and_conflicts(self):
        body = self.group_input(client_key=uuid.uuid4().hex)
        status, created = self.create(body)
        self.assertEqual(status, 200)
        room = created["id"]
        reordered = dict(body, members=[self.seed[1], dict(self.seed[0], role="member")])
        self.assertEqual(self.create(reordered), (200, created))
        self.assertEqual(self.roles(room), {"human:keyed-a": "member", "agent:keyed-b": "manager"})

        departed = self.signed_client("human", "keyed-a", "leave")
        newcomer = self.signed_client("service", "keyed-new", "join")
        management = self.signed_client("service", "membership", "members:write")
        self.assertIsNone(departed.leave(room))
        self.assertIsNone(newcomer.join(room))
        self.assertIsNone(management.set_member_role(room, kind="service", sub="keyed-new", role="manager"))
        self.assertIsNone(management.set_member_role(room, kind="agent", sub="keyed-b", role="member"))

        for retry in (body, reordered):
            self.assertEqual(self.create(retry), (200, created))
        for change in (
            dict(visibility="public"), dict(admission="managed"), dict(members=self.seed[:1]),
            dict(members=[dict(self.seed[0], role="manager"), self.seed[1]]),
        ):
            with self.subTest(change=change):
                self.assertEqual(self.create(dict(body, **change)), (409, {"error": "key_conflict"}))
        self.assertEqual(self.roles(room), {"agent:keyed-b": "member", "service:keyed-new": "manager"})

    def test_provision_key_namespaces_and_input_validation(self):
        body = self.group_input(client_key=uuid.uuid4().hex)
        status, original = self.create(body)
        self.assertEqual(status, 200)
        second_service = self.signed_client("service", "second-adapter", "provision")
        status, second = self.create(body, second_service)
        self.assertEqual(status, 200)
        self.assertNotEqual(original, second)
        with self.disposable_api(app="other") as base:
            other_app = self.app_client(base, "other", "service", "adapter", "provision")
            status, third = self.create(dict(body, visibility="public"), other_app)
            self.assertEqual(status, 200)
            self.assertNotIn(third, (original, second))
            self.assertEqual(self.create(dict(body, visibility="public"), other_app), (200, third))
        self.assertEqual(self.create(body), (200, original))
        self.assertEqual(self.create(body, second_service), (200, second))
        self.assertEqual(sql(f"""
            SELECT app, provision_creator, id FROM conversations WHERE client_key='{body["client_key"]}'
            ORDER BY app, provision_creator;
        """).splitlines(), [f"demo|service:adapter|{original['id']}",
                             f"demo|service:second-adapter|{second['id']}", f"other|service:adapter|{third['id']}"])

        pair = [dict(kind=member["kind"], sub=member["sub"]) for member in self.seed]
        direct = self.provisioner.provision("direct", pair)
        # Any pair lookup would block on this independent backend until the test releases it.
        with self.transaction_gate("LOCK TABLE conversations IN ACCESS EXCLUSIVE MODE"):
            for key in ("", None, "valid"):
                with self.subTest(kind="direct", key=key):
                    self.assertEqual(self.create(self.group_input(
                        kind="direct", admission="managed", members=pair, client_key=key,
                    )), (400, {"error": "invalid_request"}))
            for key in ("", None):
                self.assertEqual(self.create(dict(body, client_key=key)), (400, {"error": "invalid_request"}))
        self.assertEqual(self.provisioner.provision("direct", pair[::-1]), direct)
        first = self.provisioner.provision("group", self.seed, client_key=None)
        second = self.provisioner.provision("group", self.seed, client_key=None)
        self.assertNotEqual(first, second)

    def keyed_race(self, first_body, second_body, gated_principal, after_lock=""):
        before = int(sql("SELECT count(*) FROM conversations WHERE app='demo' AND kind='group'"))
        condition = f"NEW.app='demo' AND NEW.principal='{gated_principal}'"
        with self.write_gate("members", "INSERT", condition, after_lock):
            first, second = self.ordered_requests(
                self.advisory_gate(), lambda: self.create(first_body), lambda: self.create(second_body),
                second_wait="wait_event='transactionid' AND query LIKE 'INSERT INTO conversations%'",
            )
        key = first_body["client_key"]
        rows = sql(f"""
            SELECT id,visibility,admission FROM conversations
            WHERE app='demo' AND provision_creator='service:adapter' AND client_key='{key}';
        """).splitlines()
        self.assertEqual(len(rows), 1, rows)
        self.assertEqual(int(sql("SELECT count(*) FROM conversations WHERE app='demo' AND kind='group'")), before + 1)
        return first, second, rows[0].split("|")

    def test_concurrent_keyed_provision_identical_and_conflicting(self):
        for visibility in ("private", "public"):
            with self.subTest(second_visibility=visibility):
                body = self.group_input(client_key=uuid.uuid4().hex)
                first, second, [room, stored_visibility, admission] = self.keyed_race(
                    body, dict(body, visibility=visibility), "human:keyed-a",
                )
                self.assertEqual(first, (200, {"id": room}))
                expected = first if visibility == "private" else (409, {"error": "key_conflict"})
                self.assertEqual(second, expected)
                self.assertEqual((stored_visibility, admission), ("private", "open"))
                self.assertEqual(self.roles(room), {"agent:keyed-b": "manager", "human:keyed-a": "member"})

    def test_concurrent_keyed_provision_rolls_back_seed_failure(self):
        body = self.group_input(client_key=uuid.uuid4().hex)
        failed_seed = [dict(kind="human", sub="first-only"), dict(kind="human", sub="keyed-failure")]
        first, second, [room, visibility, admission] = self.keyed_race(
            dict(body, members=failed_seed), dict(body, visibility="public"), "human:keyed-failure",
            "RAISE EXCEPTION 'synthetic seed failure';",
        )
        self.assertEqual(first, (503, {"error": "storage_unavailable"}))
        self.assertEqual(second, (200, {"id": room}))
        self.assertEqual((visibility, admission), ("public", "open"))
        self.assertEqual(self.roles(room), {"agent:keyed-b": "manager", "human:keyed-a": "member"})
        self.assertEqual(sql("""
            SELECT count(*) FROM members WHERE app='demo' AND principal IN ('human:first-only','human:keyed-failure');
        """), "0")

    def test_uncertain_keyed_provision_retry(self):
        key = uuid.uuid4().hex
        body = self.group_input(client_key=key)
        request = Request(
            self.provisioner.base + self.provision_path, json.dumps(body).encode(),
            {"Authorization": "Bearer " + self.provisioner.token(), "Content-Type": "application/json"},
            method="POST",
        )
        # Discard the first response body, so the caller has no conversation ID to retain.
        with self.provisioner.http.open(request, timeout=10):
            pass
        lookup = (f"SELECT id FROM conversations WHERE app='demo' "
                  f"AND provision_creator='service:adapter' AND client_key='{key}';")
        committed = str(uuid.UUID(sql(lookup)))
        self.assertEqual(self.create(body), (200, {"id": committed}))
        self.assertEqual(sql(lookup), committed)
        self.assertEqual(self.roles(committed), {"agent:keyed-b": "manager", "human:keyed-a": "member"})

    def test_discovery_visibility_filters_and_access(self):
        app = "discovery"
        with self.disposable_api(app=app) as base:
            service = self.app_client(base, app, "service", "adapter", "provision")
            member = self.app_client(base, app, "human", "seed", "send")
            discoverer = self.app_client(base, app, "human", "reader", "discover join send history")
            unscoped = self.app_client(base, app, "human", "reader", "history")
            seeds = [dict(kind="human", sub="seed"), dict(kind="agent", sub="seed")]
            rooms = {admission: [service.provision("group", seeds, "public", admission) for _ in range(2)]
                     for admission in ("open", "managed")}
            service.provision("direct", seeds)
            service.provision("group", seeds, "private", "open")
            self.provisioner.provision("group", self.seed, "public", "open")
            open_room, managed_room = rooms["open"][0], rooms["managed"][0]
            message = member.send(open_room, "existing", "open room pre-join body")
            member.send(managed_room, "private-body", "managed room data")

            for admission in (None, "open", "managed"):
                with self.subTest(admission=admission):
                    page = discoverer.discover(admission=admission)
                    self.assertEqual(set(page), {"conversations"})
                    expected = rooms[admission] if admission else rooms["open"] + rooms["managed"]
                    self.assertCountEqual([item["id"] for item in page["conversations"]], expected)
                    for item in page["conversations"]:
                        self.assertEqual(set(item), {"id", "kind", "visibility", "admission", "created_at"})
                        self.assertEqual((item["kind"], item["visibility"]), ("group", "public"))
                        self.assertIn(item["id"], rooms[item["admission"]])

            first_open = discoverer.discover(limit=1, admission="open")
            cursor = first_open["next_cursor"]
            second_open = discoverer.discover(limit=1, cursor=cursor, admission="open")
            self.assertEqual(set(second_open), {"conversations"})
            self.assertEqual(len(second_open["conversations"]), 1)
            self.assertNotEqual(first_open["conversations"][0]["id"], second_open["conversations"][0]["id"])
            self.assertCountEqual(
                [first_open["conversations"][0]["id"], second_open["conversations"][0]["id"]],
                rooms["open"],
            )
            for admission in (None, "managed"):
                self.denied(400, discoverer.discover, cursor=cursor, admission=admission, code="invalid_request")
            self.denied(403, unscoped.discover, code="scope_denied")
            self.denied(404, discoverer.history, managed_room, code="unavailable")
            self.denied(404, discoverer.send, managed_room, "not-admitted", "denied", code="unavailable")
            self.denied(404, discoverer.join, managed_room, code="unavailable")
            self.denied(404, discoverer.history, open_room, code="unavailable")
            self.assertIsNone(discoverer.join(open_room))
            self.assertEqual(discoverer.history(open_room), [message])

    def test_discovery_keyset_ties_and_microseconds(self):
        app = "pagination"
        with self.disposable_api(app=app) as base:
            service = self.app_client(base, app, "service", "adapter", "provision")
            reader = self.app_client(base, app, "human", "reader", "discover")
            descending_ids = sorted(
                (service.provision("group", self.seed, "public", "open") for _ in range(4)), reverse=True,
            )
            for tied in (True, False):
                with self.subTest(tied=tied):
                    # For distinct timestamps, expect the reverse of UUID tie-break order.
                    rooms = descending_ids if tied else descending_ids[::-1]
                    expected = ["2030-01-02T03:04:05.%06dZ" % (123456 if tied else 123456 - i)
                                for i in range(len(rooms))]
                    for room, timestamp in zip(rooms, expected):
                        sql(f"UPDATE conversations SET created_at='{timestamp}', last_activity_at='{timestamp}' "
                            f"WHERE app='{app}' AND id='{room}';")
                    cursor = None
                    for i, (room, timestamp) in enumerate(zip(rooms, expected)):
                        page = reader.discover(limit=1, cursor=cursor)
                        self.assertEqual([(item["id"], item["created_at"]) for item in page["conversations"]],
                                         [(room, timestamp)])
                        if i < len(rooms) - 1:
                            cursor = page["next_cursor"]
                        else:
                            self.assertNotIn("next_cursor", page)

    def test_invalid_discovery_queries_do_not_reach_storage(self):
        reader = self.signed_client("human", "reader", "discover")
        for _ in range(2):
            self.provisioner.provision("group", self.seed, "public", "open")
        valid = reader.discover(limit=1)["next_cursor"]
        room = str(uuid.uuid4())
        malformed_cursors = [
            "bad!", valid + "%", urlsafe_b64encode(b"not JSON").decode().rstrip("="),
            *(urlsafe_b64encode(json.dumps(fields).encode()).decode().rstrip("=") for fields in (
                dict(v=2, t=1, id=room, a=""),
                dict(v=1, t=1, id="bad-uuid", a=""),
                dict(v=1, t=9223372036854775807, id=room, a=""),
            )),
        ]

        def storage_errors():
            with urlopen(self.base + "/metrics", timeout=2) as response:
                metrics = response.read().decode()
            return int(re.search(r"^messaging_storage_errors_total (\d+)$", metrics, re.MULTILINE)[1])

        before = storage_errors()
        invalid_queries = [
            "limit=0", "limit=101", "limit=xyz", "limit=1&limit=1", "cursor=", "cursor=" + "A" * 257,
            "cursor=a&cursor=b", "admission=", "admission=public", "admission=open&admission=open",
            "sort=id", "limit=%ZZ", "limit=1;admission=open",
        ] + [urlencode(dict(cursor=cursor)) for cursor in malformed_cursors]
        for query in invalid_queries:
            with self.subTest(query=query):
                self.assertEqual(self.http_response(reader, "GET", self.discover_path + "?" + query),
                                 (400, {"error": "invalid_request"}))
        self.assertEqual(storage_errors(), before)


class Invitations(PostgresMessagingTests):
    unavailable = (404, {"error": "unavailable"})
    accepted_conflict = (409, {"error": "invite_accepted"})

    def setUp(self):
        self.service = self.signed_client("service", "invitation-service",
                                          "provision members:write invites:read invites:write send history")
        self.alice = self.signed_client("agent", "invite-manager", "invites:read invites:write")
        # Incoming invitations span every room in the app for this typed identity.
        subject = f"invitee-{uuid.uuid4().hex}"
        self.bob = self.signed_client("human", subject, "join leave send history invites:read invites:write")
        self.bob_ref = dict(kind="human", sub=subject)
        self.bob_id = f"human:{subject}"
        self.manager_seed = dict(kind="agent", sub="invite-manager", role="manager")
        self.other_manager = dict(kind="human", sub="second-manager", role="manager")

    def group(self, *members, admission="managed"):
        return self.service.provision("group", [self.manager_seed, *members], admission=admission)

    def invite(self, room, ttl_seconds=None):
        return self.alice.create_invitation(room, **self.bob_ref, ttl_seconds=ttl_seconds)

    def invitation_action(self, actor, invite_id, action, body=None):
        return self.http_response(actor, "POST", f"/v1/invitations/{invite_id}/{action}", body)

    def assert_invite_state(self, invite_id, state, app="demo"):
        resolved = "t" if state == "pending" else "f"
        self.assertEqual(sql(f"""
            SELECT status, resolved_at IS NULL FROM invitations WHERE app='{app}' AND id='{uuid.UUID(invite_id)}';
        """), f"{state}|{resolved}")

    def assert_accepted(self, response, pending):
        status, accepted = response
        self.assertEqual(status, 200)
        self.assertIn("resolved_at", accepted)
        self.assertEqual(accepted, dict(pending, status="accepted", resolved_at=accepted["resolved_at"]))
        self.assertLessEqual(pending["created_at"], accepted["resolved_at"])
        self.assertLess(accepted["resolved_at"], pending["expires_at"])
        return accepted

    def test_manager_and_service_invitation_lifecycle(self):
        room = self.group()
        pending = self.invite(room)
        self.assertEqual(set(pending), {"id", "conversation_id", "inviter", "invitee", "status",
                                        "created_at", "expires_at"})
        self.assertEqual((pending["status"], pending["conversation_id"], pending["inviter"], pending["invitee"]),
                         ("pending", room, "agent:invite-manager", self.bob_id))
        self.assertEqual(self.bob.list_invitations(), {"invitations": [pending]})
        for actor in (self.alice, self.service):
            self.assertEqual(actor.list_room_invitations(room), {"invitations": [pending]})
        self.denied(404, self.bob.history, room, code="unavailable")
        self.denied(404, self.bob.join, room, code="unavailable")

        accepted = self.assert_accepted(self.invitation_action(self.bob, pending["id"], "accept"), pending)
        self.assertEqual(self.bob.accept_invitation(pending["id"]), accepted)
        self.assertEqual(self.roles(room), {"agent:invite-manager": "manager", self.bob_id: "member"})
        sent = self.bob.send(room, "after-accept", "admitted")
        self.assertEqual(sent["sender"], self.bob_id)
        self.assertEqual(self.bob.history(room), [sent])
        self.denied(404, self.bob.create_invitation, room, **self.bob_ref, code="unavailable")
        self.assertEqual(self.bob.list_invitations(), {"invitations": []})
        self.assertEqual(self.alice.list_room_invitations(room), {"invitations": []})

        service_invite = self.service.create_invitation(room, kind="human", sub="unadmitted")
        self.assertEqual(service_invite["inviter"], "service:invitation-service")
        self.assertIsNone(self.service.revoke_invitation(room, service_invite["id"]))
        self.assert_invite_state(service_invite["id"], "revoked")
        self.assertNotIn("service:invitation-service", self.roles(room))
        self.denied(404, self.service.history, room, code="unavailable")
        self.denied(404, self.service.send, room, "service", "no membership", code="unavailable")

    def test_invitation_scope_and_authority_denials(self):
        room = self.group(dict(kind="human", sub="ordinary"))
        pending = self.invite(room)
        invite_id = pending["id"]
        manager_without_scopes = self.signed_client("agent", "invite-manager", "join")
        invitee_without_scopes = self.signed_client("human", self.bob_ref["sub"], "history")
        self.denied(403, manager_without_scopes.create_invitation, room, **self.bob_ref, code="scope_denied")
        self.denied(403, manager_without_scopes.revoke_invitation, room, invite_id, code="scope_denied")
        self.denied(403, manager_without_scopes.list_room_invitations, room, code="scope_denied")
        self.denied(403, invitee_without_scopes.list_invitations, code="scope_denied")
        self.denied(403, invitee_without_scopes.accept_invitation, invite_id, code="scope_denied")
        self.denied(403, invitee_without_scopes.decline_invitation, invite_id, code="scope_denied")

        for subject in ("ordinary", "outsider"):
            actor = self.signed_client("human", subject, "join invites:read invites:write")
            self.denied(404, actor.create_invitation, room, kind="agent", sub="invite-manager", code="unavailable")
            self.denied(404, actor.revoke_invitation, room, invite_id, code="unavailable")
            self.denied(404, actor.list_room_invitations, room, code="unavailable")
            self.denied(404, actor.accept_invitation, invite_id, code="unavailable")
            self.denied(404, actor.decline_invitation, invite_id, code="unavailable")

        direct = self.service.provision("direct", [self.bob_ref, dict(kind="agent", sub="invite-manager")])
        missing, cross_app = (str(uuid.uuid4()) for _ in range(2))
        sql(f"""
            INSERT INTO conversations(app,id,kind,visibility,admission)
            VALUES ('other','{cross_app}','group','private','managed');
            INSERT INTO members(app,conversation,principal,role)
            VALUES ('other','{cross_app}','agent:invite-manager','manager');
        """)
        for hidden in (direct, missing, cross_app):
            for actor in (self.alice, self.service):
                self.denied(404, actor.create_invitation, hidden, **self.bob_ref, code="unavailable")
                self.denied(404, actor.revoke_invitation, hidden, invite_id, code="unavailable")
                self.denied(404, actor.list_room_invitations, hidden, code="unavailable")
        second = self.group()
        second_pending = self.invite(second)
        self.denied(404, self.alice.revoke_invitation, room, second_pending["id"], code="unavailable")
        self.assert_invite_state(invite_id, "pending")
        self.assert_invite_state(second_pending["id"], "pending")

    def test_invitation_cross_app_colliding_ids(self):
        room = self.group()
        pending = self.invite(room)
        invite_id = pending["id"]
        foreign_only = str(uuid.uuid4())
        sql(f"""
            INSERT INTO conversations(app,id,kind,visibility,admission)
            VALUES ('other','{room}','group','private','managed');
            INSERT INTO members(app,conversation,principal,role)
            VALUES ('other','{room}','human:foreign','manager');
            INSERT INTO invitations(app,id,conversation,inviter,invitee,created_at,expires_at) VALUES
              ('other','{invite_id}','{room}','human:foreign','human:foreign',now(),now() + interval '1 day'),
              ('other','{foreign_only}','{room}','human:foreign','{self.bob_id}',now(),now() + interval '1 day');
        """)
        foreign = self.signed_client("human", "foreign", "join invites:read invites:write")
        self.assertEqual(foreign.list_invitations(), {"invitations": []})
        for operation in (foreign.accept_invitation, foreign.decline_invitation):
            self.denied(404, operation, invite_id, code="unavailable")
        self.denied(404, foreign.list_room_invitations, room, code="unavailable")
        self.denied(404, foreign.create_invitation, room, **self.bob_ref, code="unavailable")
        self.denied(404, foreign.revoke_invitation, room, invite_id, code="unavailable")
        self.denied(404, self.bob.accept_invitation, foreign_only, code="unavailable")
        self.denied(404, self.bob.decline_invitation, foreign_only, code="unavailable")
        self.denied(404, self.service.revoke_invitation, room, foreign_only, code="unavailable")
        self.assertEqual(self.bob.list_invitations(), {"invitations": [pending]})
        self.assertEqual(self.service.list_room_invitations(room), {"invitations": [pending]})
        self.assertIsNone(self.service.revoke_invitation(room, invite_id))
        self.assert_invite_state(invite_id, "revoked")
        self.assert_invite_state(invite_id, "pending", app="other")
        self.assert_invite_state(foreign_only, "pending", app="other")

    def test_invitation_strict_json_and_empty_bodies(self):
        room = self.group()
        path = self.alice.path(room) + "/invitations"
        invalid = (400, {"error": "invalid_request"})
        for ttl in ("1.0", "1e0", "0", "604801", "null"):
            with self.subTest(ttl=ttl):
                body = ('{"kind":"human","sub":"invitee","ttl_seconds":' + ttl + '}').encode()
                self.assertEqual(self.http_response(self.alice, "POST", path, body), invalid)
        for body in (b'{"kind":"human","kind":"agent","sub":"invitee"}',
                     b'{"Kind":"human","sub":"invitee"}',
                     b'{"kind":"human","sub":"invitee","role":"manager"}'):
            self.assertEqual(self.http_response(self.alice, "POST", path, body), invalid)
        pending = self.invite(room)
        for body in (b"{}", b" "):
            self.assertEqual(self.http_response(self.alice, "POST", path + f"/{pending['id']}/revoke", body), invalid)
            for action in ("accept", "decline"):
                self.assertEqual(self.invitation_action(self.bob, pending["id"], action, body), invalid)
        self.assertEqual(self.bob.list_invitations(), {"invitations": [pending]})
        self.assert_invite_state(pending["id"], "pending")

    def test_invitation_typed_and_dot_subjects(self):
        room = self.group(self.other_manager)
        human = self.signed_client("human", "second-manager", "invites:write")
        refs = [("human", "x"), ("agent", "x"), ("service", "x"), ("human", "."), ("human", "..")]
        invitations = {}
        for kind, sub in refs:
            invite = human.create_invitation(room, kind=kind, sub=sub)
            self.assertEqual(invite["inviter"], "human:second-manager")
            self.assertEqual(invite["invitee"], f"{kind}:{sub}")
            invitations[(kind, sub)] = invite
        for (kind, sub), pending in invitations.items():
            actor = self.signed_client(kind, sub, "join invites:read")
            self.assertEqual(actor.list_invitations(), {"invitations": [pending]})
            self.assert_accepted(self.invitation_action(actor, pending["id"], "accept"), pending)
        self.assertEqual(self.roles(room), {"agent:invite-manager": "manager", "human:second-manager": "manager",
                                           **{f"{kind}:{sub}": "member" for kind, sub in refs}})

    def test_invitation_decline_revoke_and_reinvite(self):
        room = self.group()
        self.denied(409, self.alice.create_invitation, room, kind="agent", sub="invite-manager",
                    code="already_member")
        declined = self.invite(room)
        self.denied(409, self.invite, room, code="invite_pending")
        for _ in range(2):
            self.assertIsNone(self.bob.decline_invitation(declined["id"]))
        self.assert_invite_state(declined["id"], "declined")
        self.denied(404, self.bob.accept_invitation, declined["id"], code="unavailable")

        revoked = self.invite(room)
        self.assertNotEqual(declined["id"], revoked["id"])
        for _ in range(2):
            self.assertIsNone(self.alice.revoke_invitation(room, revoked["id"]))
        self.assert_invite_state(revoked["id"], "revoked")
        self.denied(404, self.bob.accept_invitation, revoked["id"], code="unavailable")

        fresh = self.invite(room)
        self.assertNotIn(fresh["id"], {declined["id"], revoked["id"]})
        self.assertIsNone(self.service.remove_member(room, **self.bob_ref))
        self.assertEqual(self.bob.list_invitations(), {"invitations": [fresh]})
        self.assert_accepted(self.invitation_action(self.bob, fresh["id"], "accept"), fresh)
        self.denied(409, self.invite, room, code="already_member")

    def test_accepted_invitation_replay_after_role_change_leave_and_rejoin(self):
        room = self.group(admission="open")
        pending = self.invite(room)
        invite_id = pending["id"]
        accepted = self.assert_accepted(self.invitation_action(self.bob, invite_id, "accept"), pending)
        self.denied(409, self.alice.revoke_invitation, room, invite_id, code="invite_accepted")
        self.denied(409, self.bob.decline_invitation, invite_id, code="invite_accepted")
        self.assertIsNone(self.service.set_member_role(room, **self.bob_ref, role="manager"))
        self.assertEqual(self.bob.accept_invitation(invite_id), accepted)
        self.assertEqual(self.roles(room)[self.bob_id], "manager")
        self.assertIsNone(self.bob.leave(room))
        self.denied(404, self.bob.accept_invitation, invite_id, code="unavailable")
        self.denied(404, self.bob.decline_invitation, invite_id, code="unavailable")
        self.assertNotIn(self.bob_id, self.roles(room))

        self.assertIsNone(self.bob.join(room))
        # Even an UPDATE to the same role would create a new PostgreSQL row version.
        member_version = f"""
            SELECT role, xmin FROM members WHERE app='demo' AND conversation='{room}' AND principal='{self.bob_id}';
        """
        before = sql(member_version)
        self.assertTrue(before.startswith("member|"), before)
        self.assertEqual(self.bob.accept_invitation(invite_id), accepted)
        self.denied(409, self.bob.decline_invitation, invite_id, code="invite_accepted")
        self.assertEqual(sql(member_version), before)
        self.assert_invite_state(invite_id, "accepted")

    def test_open_join_closes_live_and_overdue_invitations(self):
        live_room, overdue_room = (self.group(admission="open") for _ in range(2))
        live = self.invite(live_room)
        overdue = self.invite(overdue_room, ttl_seconds=1)
        sleep(1.2)
        for room, invite, terminal in ((live_room, live, "superseded"), (overdue_room, overdue, "expired")):
            with self.subTest(terminal=terminal):
                self.assertIsNone(self.bob.join(room))
                self.assert_invite_state(invite["id"], terminal)
                self.assertIsNone(self.alice.revoke_invitation(room, invite["id"]))
                self.assert_invite_state(invite["id"], terminal)
                self.assertIsNone(self.service.remove_member(room, **self.bob_ref))
                self.denied(404, self.bob.accept_invitation, invite["id"], code="unavailable")
                self.assertNotIn(self.bob_id, self.roles(room))
                fresh = self.invite(room)
                self.assertNotEqual(fresh["id"], invite["id"])
                self.assert_invite_state(fresh["id"], "pending")
        # Verify cursor pagination across incoming invitations and room invitations.
        p1 = self.bob.list_invitations(limit=1)
        self.assertEqual(len(p1["invitations"]), 1)
        self.assertIn("next_cursor", p1)
        p2 = self.bob.list_invitations(limit=1, cursor=p1["next_cursor"])
        self.assertEqual(set(p2), {"invitations"})
        self.assertEqual(len(p2["invitations"]), 1)
        self.assertNotEqual(p1["invitations"][0]["id"], p2["invitations"][0]["id"])
        carol_invite = self.alice.create_invitation(live_room, kind="human", sub="carol-page")
        rp1 = self.alice.list_room_invitations(live_room, limit=1)
        self.assertEqual(len(rp1["invitations"]), 1)
        self.assertIn("next_cursor", rp1)
        rp2 = self.alice.list_room_invitations(live_room, limit=1, cursor=rp1["next_cursor"])
        self.assertEqual(set(rp2), {"invitations"})
        self.assertEqual(len(rp2["invitations"]), 1)
        self.assertNotEqual(rp1["invitations"][0]["id"], rp2["invitations"][0]["id"])
        self.assertIn(carol_invite["id"], {rp1["invitations"][0]["id"], rp2["invitations"][0]["id"]})

    def test_invitation_expiry_and_lazy_resolution(self):
        revoke_room, recreate_room = (self.group() for _ in range(2))
        # First ensure the invite is listed, then wait for PostgreSQL to cross both expiries.
        revoke_me = self.invite(revoke_room, ttl_seconds=1)
        self.assertEqual(self.bob.list_invitations(), {"invitations": [revoke_me]})
        self.assertEqual(self.alice.list_room_invitations(revoke_room), {"invitations": [revoke_me]})
        recreate_me = self.invite(recreate_room, ttl_seconds=1)
        sleep(1.2)
        self.assertEqual(self.bob.list_invitations(), {"invitations": []})
        for room, pending in ((revoke_room, revoke_me), (recreate_room, recreate_me)):
            self.assertEqual(self.alice.list_room_invitations(room), {"invitations": []})
            self.denied(404, self.bob.accept_invitation, pending["id"], code="unavailable")
            self.assertNotIn(self.bob_id, self.roles(room))
            self.assert_invite_state(pending["id"], "pending")
        self.assertIsNone(self.alice.revoke_invitation(revoke_room, revoke_me["id"]))
        self.assert_invite_state(revoke_me["id"], "expired")
        replacement = self.invite(recreate_room)
        self.assertNotEqual(replacement["id"], recreate_me["id"])
        self.assert_invite_state(recreate_me["id"], "expired")
        self.assert_invite_state(replacement["id"], "pending")
        self.assertEqual(self.bob.list_invitations(), {"invitations": [replacement]})

    def test_accept_and_revoke_orderings(self):
        for first_action in ("accept", "revoke"):
            with self.subTest(first=first_action):
                room = self.group()
                pending = self.invite(room)

                def accept():
                    return self.invitation_action(self.bob, pending["id"], "accept")

                def revoke():
                    return self.response(self.alice, room, f"invitations/{pending['id']}/revoke")

                if first_action == "accept":
                    first, second = self.ordered_writes(room, "members", "INSERT", accept, revoke)
                    self.assert_accepted(first, pending)
                    self.assertEqual(second, self.accepted_conflict)
                    self.assertEqual(self.roles(room).get(self.bob_id), "member")
                    self.assert_invite_state(pending["id"], "accepted")
                else:
                    first, second = self.ordered_writes(room, "invitations", "UPDATE", revoke, accept)
                    self.assertEqual((first, second), ((204, None), self.unavailable))
                    self.assertNotIn(self.bob_id, self.roles(room))
                    self.assert_invite_state(pending["id"], "revoked")

    def test_concurrent_accept_replays_same_invitation(self):
        room = self.group()
        pending = self.invite(room)

        def accept():
            return self.invitation_action(self.bob, pending["id"], "accept")

        first, second = self.ordered_writes(room, "members", "INSERT", accept, accept)
        self.assert_accepted(first, pending)
        self.assertEqual(first, second)
        self.assertEqual(self.roles(room), {"agent:invite-manager": "manager", self.bob_id: "member"})
        self.assert_invite_state(pending["id"], "accepted")

    def test_invitation_authority_loss_orderings(self):
        for action in ("create", "revoke"):
            for lose_by in ("remove", "demote"):
                for first_actor in ("manager", "service"):
                    with self.subTest(action=action, lose_by=lose_by, first=first_actor):
                        self.check_authority_race(action, lose_by, first_actor)

    def check_authority_race(self, action, lose_by, first_actor):
        room = self.group(self.other_manager)
        pending = self.invite(room) if action == "revoke" else None
        target = dict(kind="agent", sub="invite-manager")

        def manager_action():
            if action == "create":
                return self.response(self.alice, room, "invitations", self.bob_ref)
            return self.response(self.alice, room, f"invitations/{pending['id']}/revoke")

        def lose_authority():
            if lose_by == "remove":
                return self.response(self.service, room, "members/remove", target)
            return self.response(self.service, room, "members/role", dict(target, role="member"))

        if first_actor == "manager":
            gate_operation = "INSERT" if action == "create" else "UPDATE"
            invite_reply, authority_reply = self.ordered_writes(
                room, "invitations", gate_operation, manager_action, lose_authority,
            )
            if action == "create":
                status, created = invite_reply
                self.assertEqual(status, 200)
                self.assertEqual((created["inviter"], created["invitee"]), ("agent:invite-manager", self.bob_id))
                self.assert_invite_state(created["id"], "pending")
            else:
                self.assertEqual(invite_reply, (204, None))
                self.assert_invite_state(pending["id"], "revoked")
        else:
            gate_operation = "DELETE" if lose_by == "remove" else "UPDATE"
            authority_reply, invite_reply = self.ordered_writes(
                room, "members", gate_operation, lose_authority, manager_action,
            )
            self.assertEqual(invite_reply, self.unavailable)
            if pending is None:
                self.assertEqual(self.service.list_room_invitations(room), {"invitations": []})
            else:
                self.assert_invite_state(pending["id"], "pending")
        self.assertEqual(authority_reply, (204, None))
        expected = {"human:second-manager": "manager"}
        if lose_by == "demote":
            expected["agent:invite-manager"] = "member"
        self.assertEqual(self.roles(room), expected)

    def test_accept_and_remove_invitee_orderings(self):
        for first_action in ("accept", "remove"):
            with self.subTest(first=first_action):
                room = self.group()
                pending = self.invite(room)

                def accept():
                    return self.invitation_action(self.bob, pending["id"], "accept")

                def remove():
                    return self.response(self.service, room, "members/remove", self.bob_ref)

                if first_action == "accept":
                    accepted, removed = self.ordered_writes(room, "members", "INSERT", accept, remove)
                    self.assertNotIn(self.bob_id, self.roles(room))
                    self.assertEqual(accept(), self.unavailable)
                    self.denied(404, self.bob.decline_invitation, pending["id"], code="unavailable")
                else:
                    # An absent target issues no DELETE. Gate its membership read after the room lock.
                    gate = self.transaction_gate("LOCK TABLE members IN ACCESS EXCLUSIVE MODE")
                    removed, accepted = self.ordered_requests(
                        gate, remove, accept,
                        first_wait="wait_event='relation' AND query LIKE 'SELECT role FROM members%'",
                    )
                    self.assertEqual(self.roles(room).get(self.bob_id), "member")
                self.assertEqual(removed, (204, None))
                self.assert_accepted(accepted, pending)
                self.assert_invite_state(pending["id"], "accepted")

    def test_accept_waits_past_expiry_and_strict_microsecond_boundary(self):
        room = self.group()
        pending = self.invite(room, ttl_seconds=4)
        invite_id = pending["id"]
        gate = self.transaction_gate(
            f"PERFORM id FROM conversations WHERE app='demo' AND id='{room}' FOR UPDATE",
        )
        with ThreadPoolExecutor(max_workers=1) as pool:
            with gate as controller:
                accept = pool.submit(self.invitation_action, self.bob, invite_id, "accept")
                waiter = self.waiting_backend(controller, accept, CONVERSATION_LOCK_WAIT,
                                              "accept did not queue on the conversation row")
                self.assertEqual(sql(f"""
                    SELECT a.query_start < i.expires_at AND clock_timestamp() < i.expires_at
                    FROM pg_stat_activity a CROSS JOIN invitations i
                    WHERE a.pid={waiter} AND i.app='demo' AND i.id='{invite_id}';
                """), "t", "accept must already be blocked while its invitation is live")
                sql(f"""
                    SELECT pg_sleep(greatest(0, extract(epoch FROM expires_at - clock_timestamp())) + 0.05)
                    FROM invitations WHERE app='demo' AND id='{invite_id}';
                """)
                self.assertFalse(accept.done())
            self.assertEqual(accept.result(timeout=5), self.unavailable)
        self.assertNotIn(self.bob_id, self.roles(room))
        self.assert_invite_state(invite_id, "pending")
        # Exercise the real PostgreSQL CHECK (status <> 'accepted' OR expires_at > resolved_at)
        # constraint at -1us (accepted), 0us (exact equality -> 23514), and +1us (23514).
        probe = sql(f"""
            BEGIN;
            CREATE TEMP TABLE _boundary_probe(delta int, outcome text) ON COMMIT DROP;
            DO $$
            DECLARE
                d int;
                res text;
            BEGIN
                FOREACH d IN ARRAY ARRAY[-1, 0, 1] LOOP
                    BEGIN
                        UPDATE invitations
                        SET status = 'accepted',
                            resolved_at = expires_at + d * interval '1 microsecond'
                        WHERE app = 'demo' AND id = '{invite_id}';
                        res := 'accepted';
                        RAISE EXCEPTION 'rollback_subtx';
                    EXCEPTION
                        WHEN check_violation THEN
                            res := 'rejected_23514';
                        WHEN raise_exception THEN
                            NULL;
                    END;
                    INSERT INTO _boundary_probe VALUES (d, res);
                END LOOP;
            END $$;
            SELECT delta, outcome FROM _boundary_probe ORDER BY delta;
            ROLLBACK;
        """).splitlines()
        self.assertEqual(probe, ["-1|accepted", "0|rejected_23514", "1|rejected_23514"])
        self.assert_invite_state(invite_id, "pending")


class OutboxWorker(PostgresMessagingTests):
    @staticmethod
    def new_app():
        return f"outbox-{uuid.uuid4().hex[:8]}"

    def room_and_clients(self, base, app):
        provisioner = self.app_client(base, app, "service", "adapter", "provision")
        sender = self.app_client(base, app, "human", "a", "send history")
        room = provisioner.provision("group", [
            dict(kind="human", sub="a"), dict(kind="agent", sub="b"),
        ])
        return provisioner, sender, room

    @staticmethod
    def channel(app, room):
        return f"messaging:v1:app:{app}:conv:{room.lower()}"

    @staticmethod
    def seed_pending_event(app, room, created_at="statement_timestamp()", next_attempt_at="statement_timestamp()"):
        sql(f"""
            INSERT INTO conversations(app,id,kind,visibility,admission)
                VALUES ('{app}','{room}','group','private','managed');
            INSERT INTO messages(app,conversation,seq,sender,client_key,body,send_hash)
                VALUES ('{app}','{room}',1,'human:a','seed-key','seeded body',repeat('0',64));
            INSERT INTO outbox(app,conversation,seq,event_type,created_at,next_attempt_at)
                VALUES ('{app}','{room}',1,'message.created.v1',{created_at},{next_attempt_at});
        """)

    @staticmethod
    def remove_seeded(app, room):
        sql(f"""
            DELETE FROM outbox WHERE app='{app}' AND conversation='{room}';
            DELETE FROM messages WHERE app='{app}' AND conversation='{room}';
            DELETE FROM conversations WHERE app='{app}' AND id='{room}';
        """)

    @staticmethod
    def blocked_outbox_backend(gate_pid):
        pids = sql(f"""
            SELECT pid FROM pg_stat_activity
            WHERE datname=current_database() AND usename='messaging' AND state='active'
              AND wait_event_type='Lock' AND wait_event='advisory'
              AND {gate_pid}=ANY(pg_blocking_pids(pid))
              AND query LIKE 'UPDATE outbox%';
        """).splitlines()
        return int(pids[0]) if len(pids) == 1 else None

    def test_outbox_hint_payload_zero_subscribers_and_metrics(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base, self.disposable_worker(app=app) as (name, worker_base):
            _, sender, room = self.room_and_clients(base, app)
            first = sender.send(room, "first-key", "first-secret-body")
            row = self.wait_outbox(
                app, room, lambda value: value["published"], timeout=30, description="first outbox publication",
            )
            self.assertEqual(
                (row["attempts"], row["leased"], row["has_leased_until"], row["has_next_attempt"]),
                (1, False, False, False),
            )
            self.wait_metrics(worker_base, lambda metrics: (
                metrics.get("messaging_outbox_zero_subscriber_publishes_total", 0) >= 1
                and metrics.get("messaging_outbox_published_total", 0) >= 1
                and metrics.get("messaging_outbox_backlog") == 0
                and metrics.get("messaging_outbox_active_leases") == 0
            ), timeout=10, description="zero-subscriber publish counters")

            channel = self.channel(app, room)
            client_key = f"key-{uuid.uuid4().hex}"
            secret = "secret-body-never-in-hint"
            with self.redis_subscriber(channel) as next_hint:
                second = sender.send(room, client_key, secret)
                received, hint = next_hint(timeout=15)
                payload = next_hint.last_raw
                row = self.wait_outbox(
                    app, room, lambda value: value["published"], timeout=30, seq=2,
                    description="second outbox publication",
                )
            self.assertEqual(received, channel)
            self.assertEqual(set(hint), {
                "schema_version", "event_id", "event_type", "app", "conversation_id", "seq", "created_at",
            })
            self.assertEqual(hint["schema_version"], 1)
            self.assertEqual(hint["event_id"], row["id"].lower())
            self.assertRegex(hint["event_id"], r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
            self.assertEqual(hint["event_type"], "message.created.v1")
            self.assertEqual(hint["app"], app)
            self.assertEqual(hint["conversation_id"], room.lower())
            self.assertEqual(hint["seq"], 2)
            self.assertRegex(hint["created_at"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")
            for forbidden in (secret, second["id"], "human:a", client_key, "sender", "client_key",
                              "lease_token", "attempt_count", first["text"]):
                self.assertNotIn(forbidden, payload)

            for path in ("/healthz", "/readyz"):
                status, headers = self.http_status_headers(worker_base, path)
                self.assertEqual(status, 200, path)
                self.assertEqual(headers.get("Cache-Control"), "no-store", path)
            status, headers, metrics = parse_metrics(worker_base)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("Cache-Control"), "no-store")
            for metric in OUTBOX_METRICS:
                self.assertIn(metric, metrics)
            with urlopen(worker_base + "/metrics", timeout=5) as response:
                body = response.read().decode("utf-8")
            logs = subprocess.check_output(
                ["docker", "logs", name], stderr=subprocess.STDOUT, text=True, timeout=10,
            )
            for forbidden in (app, room, room.lower(), row["id"], row["id"].lower(), second["id"],
                              secret, first["text"], client_key, messaging_password(),
                              redis_password(), redis_test_password()):
                self.assertNotIn(forbidden, body)
                self.assertNotIn(forbidden, logs)

    def test_broker_offline_during_commit_and_recovery(self):
        app = self.new_app()
        overrides = {
            "OUTBOX_POLL_INTERVAL": "50ms", "OUTBOX_RETRY_BASE": "100ms", "OUTBOX_RETRY_MAX": "400ms",
            "OUTBOX_BROKER_COOLDOWN_BASE": "100ms", "OUTBOX_BROKER_COOLDOWN_MAX": "300ms",
        }
        with self.disposable_api(app=app) as base, self.disposable_worker(app=app, extra_env=overrides) as (
            name, worker_base,
        ):
            _, sender, room = self.room_and_clients(base, app)
            with ExitStack() as cold_stack:
                try:
                    subprocess.run(COMPOSE + ["stop", "redis"], check=True, capture_output=True, text=True, timeout=30)
                    self.assertEqual(self.http_status_headers(base, "/readyz")[0], 200)
                    sent = sender.send(room, "offline-key", "committed while broker offline")
                    self.assertEqual(sender.send(room, "offline-key", "committed while broker offline"), sent)
                    self.assertEqual(sender.history(room), [sent])

                    # Verify a cold worker can start cleanly while Redis is already offline.
                    cold_app = self.new_app()
                    _, cold_base = cold_stack.enter_context(
                        self.disposable_worker(app=cold_app, wait_ready=False),
                    )
                    self.assertEqual(self.http_status_headers(cold_base, "/healthz")[0], 200)
                    self.assertEqual(self.http_json(cold_base, "/readyz"), (503, {"error": "unready"}))

                    self.wait_until(
                        "worker liveness while redis is offline",
                        lambda: self.http_status_headers(worker_base, "/healthz")[0] == 200, timeout=20,
                    )

                    def unready():
                        status, body = self.http_json(worker_base, "/readyz")
                        return (status, body) if status == 503 and body.get("error") == "unready" else None

                    self.assertEqual(self.wait_until("worker reports unready", unready, 20), (503, {"error": "unready"}))
                    row = self.wait_outbox(app, room, lambda value: not value["published"] and value["attempts"] >= 1,
                                           timeout=30, description="failed publish with retry scheduled")
                    self.assertTrue(row["has_next_attempt"])
                    self.wait_metrics(worker_base, lambda metrics: (
                        metrics.get("messaging_outbox_backlog", 0) >= 1
                        and metrics.get("messaging_outbox_oldest_unpublished_age_seconds", 0) > 0
                        and metrics.get("messaging_outbox_publish_errors_total", 0) >= 1
                        and metrics.get("messaging_outbox_retries_scheduled_total", 0) >= 1
                    ), timeout=30, description="offline broker metrics")
                    self.assertEqual(sql(f"""
                        SELECT count(*) FROM outbox WHERE app='{app}' AND conversation='{uuid.UUID(room)}'
                          AND published_at IS NULL;
                    """), "1")
                finally:
                    subprocess.run(COMPOSE + ["start", "redis"], check=True, capture_output=True, text=True, timeout=30)
                    self.wait_redis_healthy()

                wait_http(cold_base, "/readyz", 200, timeout=30)

                def recovered():
                    status, _ = self.http_status_headers(worker_base, "/readyz")
                    row = self.outbox_row(app, room)
                    return row if status == 200 and row["published"] else None

                row = self.wait_until("worker recovery and publication", recovered, timeout=40)
                self.assertEqual((row["leased"], row["has_leased_until"], row["has_next_attempt"]), (False, False, False))
                self.assertGreaterEqual(row["attempts"], 2)
                self.wait_metrics(worker_base, lambda metrics: (
                    metrics.get("messaging_outbox_backlog") == 0
                    and metrics.get("messaging_outbox_oldest_unpublished_age_seconds") == 0
                    and metrics.get("messaging_outbox_published_total", 0) >= 1
                ), timeout=30, description="recovered broker metrics")

    def test_crash_after_publish_before_mark_duplicate_event_id_and_lease_expiry(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base:
            _, sender, room = self.room_and_clients(base, app)
            channel = self.channel(app, room)
            condition = (
                f"OLD.published_at IS NULL AND NEW.published_at IS NOT NULL "
                f"AND NEW.app='{app}' AND NEW.conversation='{uuid.UUID(room)}'"
            )
            with self.redis_subscriber(channel) as next_hint:
                with self.write_gate("outbox", "UPDATE OF published_at", condition):
                    with self.advisory_gate(idle_timeout="30s") as gate_pid:
                        with self.disposable_worker(app=app, extra_env={
                            "OUTBOX_LEASE_DURATION": "2s", "OUTBOX_PUBLISH_TIMEOUT": "1s",
                            "OUTBOX_MARK_TIMEOUT": "5s", "OUTBOX_DRAIN_TIMEOUT": "7s",
                            "OUTBOX_POLL_INTERVAL": "50ms",
                        }) as (worker_name, _):
                            sent = sender.send(room, "crash-key", "delivered exactly once in history")
                            row = self.outbox_row(app, room)
                            received, hint = next_hint(timeout=20)
                            self.assertEqual(received, channel)
                            self.assertEqual(
                                (hint["event_id"], hint["seq"], hint["conversation_id"]),
                                (row["id"].lower(), 1, room.lower()),
                            )
                            worker_pid = self.wait_until(
                                "worker mark blocked on the advisory gate",
                                lambda: self.blocked_outbox_backend(gate_pid), timeout=10,
                            )
                            subprocess.run(
                                ["docker", "kill", "-s", "SIGKILL", worker_name],
                                check=True, capture_output=True, timeout=15,
                            )
                            if sql(f"SELECT count(*) FROM pg_stat_activity WHERE pid={worker_pid}") != "0":
                                sql(f"SELECT pg_terminate_backend({worker_pid})")
                            self.wait_until(
                                "killed worker backend exit",
                                lambda: sql(f"SELECT count(*) FROM pg_stat_activity WHERE pid={worker_pid}") == "0",
                                timeout=10,
                            )
                    rolled_back = self.outbox_row(app, room)
                    self.assertEqual(
                        (rolled_back["published"], rolled_back["attempts"],
                         rolled_back["leased"], rolled_back["has_leased_until"]),
                        (False, 1, True, True),
                    )
                    # Claim committed separately before Redis I/O (attempts=1, leased=True survived
                    # mark rollback), and the rolled-back mark left no lingering row lock.
                    self.assertEqual(sql(f"""
                        SELECT id FROM outbox WHERE id='{row["id"]}' AND app='{app}' FOR UPDATE NOWAIT;
                    """), row["id"])
                with self.disposable_worker(app=app, extra_env={
                    "OUTBOX_LEASE_DURATION": "2s", "OUTBOX_PUBLISH_TIMEOUT": "1s",
                    "OUTBOX_MARK_TIMEOUT": "2s", "OUTBOX_DRAIN_TIMEOUT": "5s",
                    "OUTBOX_POLL_INTERVAL": "50ms",
                }) as (_, worker_base):
                    received, hint = next_hint(timeout=20)
                    self.assertEqual(received, channel)
                    self.assertEqual(
                        (hint["event_id"], hint["seq"], hint["conversation_id"]),
                        (row["id"].lower(), 1, room.lower()),
                    )
                    final = self.wait_outbox(
                        app, room, lambda value: value["published"], timeout=10,
                        description="recovered publication",
                    )
                    self.assertEqual(
                        (final["attempts"], final["leased"], final["has_leased_until"],
                         final["has_next_attempt"]),
                        (2, False, False, False),
                    )
                    self.wait_metrics(worker_base, lambda metrics: (
                        metrics.get("messaging_outbox_lease_recoveries_total", 0) >= 1
                        and metrics.get("messaging_outbox_published_total", 0) >= 1
                    ), timeout=10, description="lease recovery metrics")
            self.assertEqual(sender.history(room), [sent])

    def test_concurrent_workers_exclusivity_fencing_and_no_lock_across_io(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base:
            provisioner, sender, room = self.room_and_clients(base, app)
            sent = sender.send(room, "part-a", "unclaimed message")
            row = self.outbox_row(app, room)
            self.assertEqual((row["attempts"], row["published"], row["has_next_attempt"]), (0, False, True))
            token = str(uuid.uuid4())
            # Park the pending row so the idle metrics worker cannot claim it
            # before the committed lease is simulated.
            sql(f"""
                UPDATE outbox SET next_attempt_at=statement_timestamp() + interval '1 hour'
                WHERE id='{row["id"]}' AND app='{app}';
            """)
            with self.disposable_worker(app=app, extra_env={"OUTBOX_POLL_INTERVAL": "30s"}) as (
                _, metrics_base,
            ):
                sleep(.5)
                sql(f"""
                    UPDATE outbox SET lease_token='{token}'::uuid,
                        leased_until=statement_timestamp() + interval '10 seconds',
                        next_attempt_at=statement_timestamp() + interval '10 seconds',
                        attempt_count=1
                    WHERE id='{row["id"]}' AND app='{app}';
                """)
                self.wait_metrics(metrics_base, lambda metrics: (
                    metrics.get("messaging_outbox_active_leases") == 1
                    and metrics.get("messaging_outbox_backlog") == 1
                ), timeout=10, description="active lease observable via /metrics")
                # Isolate lease_token fencing while published_at IS NULL and a replacement lease is active.
                replacement_token = str(uuid.uuid4())
                sql(f"""
                    UPDATE outbox SET lease_token='{replacement_token}'::uuid,
                        leased_until=statement_timestamp() + interval '10 seconds',
                        next_attempt_at=statement_timestamp() + interval '10 seconds',
                        attempt_count=2
                    WHERE id='{row["id"]}' AND app='{app}';
                """)
                self.assertEqual(sql(f"""
                    WITH updated AS (
                        UPDATE outbox SET published_at=statement_timestamp(), leased_until=NULL,
                            lease_token=NULL, next_attempt_at=NULL
                        WHERE id='{row["id"]}' AND app='{app}' AND published_at IS NULL
                          AND lease_token='{token}' RETURNING 1
                    ) SELECT count(*) FROM updated;
                """), "0")
                self.assertEqual(sql(f"""
                    WITH updated AS (
                        UPDATE outbox SET leased_until=NULL, lease_token=NULL,
                            next_attempt_at=statement_timestamp()
                        WHERE id='{row["id"]}' AND app='{app}' AND published_at IS NULL
                          AND lease_token='{token}' RETURNING 1
                    ) SELECT count(*) FROM updated;
                """), "0")
                # Restore token_A with a short lease so Worker B reclaims it after expiry.
                sql(f"""
                    UPDATE outbox SET lease_token='{token}'::uuid,
                        leased_until=statement_timestamp() + interval '200 milliseconds',
                        next_attempt_at=statement_timestamp() + interval '200 milliseconds',
                        attempt_count=1
                    WHERE id='{row["id"]}' AND app='{app}';
                """)
            self.wait_until(
                "simulated lease expiry",
                lambda: sql(f"""
                    SELECT leased_until <= statement_timestamp() FROM outbox WHERE id='{row["id"]}';
                """) == "t", timeout=10,
            )
            with self.disposable_worker(app=app, extra_env={"OUTBOX_POLL_INTERVAL": "50ms"}) as (
                _, worker_base,
            ):
                final = self.wait_outbox(
                    app, room, lambda value: value["published"], timeout=30,
                    description="worker B reclaims the simulated lease",
                )
                self.assertEqual(
                    (final["attempts"], final["leased"], final["has_leased_until"], final["has_next_attempt"]),
                    (2, False, False, False),
                )
                published_at = final["published_at"]
                self.wait_metrics(worker_base, lambda metrics: (
                    metrics.get("messaging_outbox_published_total", 0) >= 1
                ), timeout=10)
                self.assertEqual(sql(f"""
                    WITH updated AS (
                        UPDATE outbox SET published_at=statement_timestamp(), leased_until=NULL,
                            lease_token=NULL, next_attempt_at=NULL
                        WHERE id='{row["id"]}' AND app='{app}' AND published_at IS NULL
                          AND lease_token='{token}' RETURNING 1
                    ) SELECT count(*) FROM updated;
                """), "0")
                self.assertEqual(sql(f"""
                    WITH updated AS (
                        UPDATE outbox SET leased_until=NULL, lease_token=NULL,
                            next_attempt_at=statement_timestamp()
                        WHERE id='{row["id"]}' AND app='{app}' AND published_at IS NULL
                          AND lease_token='{token}' RETURNING 1
                    ) SELECT count(*) FROM updated;
                """), "0")
                self.assertEqual(self.outbox_row(app, room)["published_at"], published_at)

            rooms = [provisioner.provision("group", [
                dict(kind="human", sub="a"), dict(kind="agent", sub="b"),
            ]) for _ in range(2)]
            channels = [self.channel(app, value) for value in rooms]
            for index in range(20):
                room = rooms[index % 2]
                sent = sender.send(room, f"concurrent-{index}", f"concurrent body {index}")
                self.assertEqual(sent["seq"], index // 2 + 1)
            # Park all 20 events until both workers are ready, then release together for real contention.
            sql(f"""
                UPDATE outbox SET next_attempt_at=statement_timestamp() + interval '1 hour'
                WHERE app='{app}' AND conversation IN ('{uuid.UUID(rooms[0])}','{uuid.UUID(rooms[1])}');
            """)
            with self.redis_subscriber(*channels) as next_hint:
                with ExitStack() as stack:
                    workers = [
                        stack.enter_context(self.disposable_worker(
                            app=app, extra_env={"OUTBOX_POLL_INTERVAL": "20ms"},
                        ))
                        for _ in range(2)
                    ]
                    sql(f"""
                        UPDATE outbox SET next_attempt_at=statement_timestamp()
                        WHERE app='{app}' AND conversation IN ('{uuid.UUID(rooms[0])}','{uuid.UUID(rooms[1])}');
                    """)
                    received = [next_hint(timeout=30) for _ in range(20)]
                    sequences = {channel: [] for channel in channels}
                    event_ids = set()
                    for received_channel, hint in received:
                        self.assertIn(received_channel, channels)
                        self.assertEqual(set(hint), {
                            "schema_version", "event_id", "event_type", "app", "conversation_id",
                            "seq", "created_at",
                        })
                        self.assertEqual(hint["schema_version"], 1)
                        self.assertEqual(hint["event_type"], "message.created.v1")
                        self.assertEqual(hint["app"], app)
                        self.assertRegex(hint["event_id"],
                                         r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
                        self.assertRegex(hint["created_at"],
                                         r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")
                        self.assertEqual(self.channel(app, hint["conversation_id"]), received_channel)
                        sequences[received_channel].append(hint["seq"])
                        event_ids.add(hint["event_id"])
                    self.assertEqual(len(event_ids), 20)
                    for channel in channels:
                        self.assertEqual(sorted(sequences[channel]), list(range(1, 11)))

                    def drained():
                        metrics = [parse_metrics(worker_base)[2] for _, worker_base in workers]
                        done = sql(f"""
                            SELECT count(*) FROM outbox
                            WHERE app='{app}' AND conversation IN ('{uuid.UUID(rooms[0])}','{uuid.UUID(rooms[1])}')
                              AND published_at IS NOT NULL AND lease_token IS NULL;
                        """)
                        if done == "20" and all(value.get("messaging_outbox_backlog") == 0 for value in metrics):
                            return metrics
                        return None

                    metrics = self.wait_until("concurrent workers drain both rooms", drained, timeout=40)
                    self.assertEqual(sum(value.get("messaging_outbox_published_total", 0) for value in metrics), 20)

    def test_redis_acl_tenant_isolation_log_hygiene_and_graceful_shutdown(self):
        other_channel = f"messaging:v1:app:other:conv:{uuid.uuid4()}"
        for arguments in (("PING",), ("PUBLISH", other_channel, "{}")):
            result = self.redis_cli(*arguments)
            self.assertIn("NOAUTH", result.stdout + result.stderr)

        result = self.redis_cli("PING", auth=uuid.uuid4().hex, user="worker")
        self.assertIn("WRONGPASS", result.stdout + result.stderr)
        demo_channel = f"messaging:v1:app:demo:conv:{uuid.uuid4()}"
        result = self.redis_cli("PING", auth=redis_password(), user="worker")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PONG", result.stdout)
        result = self.redis_cli("PUBLISH", demo_channel, "{}", auth=redis_password(), user="worker")
        self.assertEqual(result.returncode, 0, result.stderr)
        result = self.redis_cli(
            "PUBLISH", f"messaging:v1:app:other:conv:{uuid.uuid4()}", "{}",
            auth=redis_password(), user="worker",
        )
        self.assertIn("NOPERM", result.stdout + result.stderr)
        result = self.redis_cli(
            "SUBSCRIBE", demo_channel, auth=redis_password(), user="worker", timeout=5,
        )
        self.assertIn("NOPERM", result.stdout + result.stderr)

        app = self.new_app()
        bad_password = uuid.uuid4().hex
        bad_url = f"redis://testsub:{bad_password}@redis:6379/0"
        with self.disposable_api(app=app) as base, self.disposable_worker(
            app=app, redis_url=bad_url, wait_ready=False,
        ) as (worker_name, worker_base):
            self.assertEqual(self.http_status_headers(worker_base, "/healthz")[0], 200)
            self.assertEqual(self.http_json(worker_base, "/readyz"), (503, {"error": "unready"}))
            _, sender, room = self.room_and_clients(base, app)
            sent = sender.send(room, "auth-failure", "must not be delivered")
            self.wait_metrics(worker_base, lambda metrics: (
                metrics.get("messaging_outbox_publish_errors_total", 0) >= 1
                and metrics.get("messaging_outbox_retries_scheduled_total", 0) >= 1
            ), timeout=20, description="redis auth publish failure")
            row = self.outbox_row(app, room)
            self.assertFalse(row["published"])
            logs = subprocess.check_output(
                ["docker", "logs", worker_name], stderr=subprocess.STDOUT, text=True, timeout=10,
            )
            self.assertTrue(
                any(entry.get("category") == "redis_auth_error" for entry in parse_json_logs(logs)),
                f"expected a sanitized redis_auth_error log entry, got: {logs}",
            )
            for forbidden in (bad_password, bad_url, app, self.channel(app, room), room, row["id"],
                              "auth-failure", sent["text"], "redis://"):
                self.assertNotIn(forbidden, logs)

        app_a, app_b = self.new_app(), self.new_app()
        room_a, room_b = uuid.uuid4(), uuid.uuid4()
        try:
            self.seed_pending_event(app_a, room_a)
            self.seed_pending_event(app_b, room_b)
            with self.disposable_worker(app=app_a) as (_, worker_base):
                self.wait_outbox(app_a, room_a, lambda value: value["published"], timeout=30,
                                 description="tenant A publication")
                self.wait_metrics(worker_base, lambda metrics: (
                    metrics.get("messaging_outbox_backlog") == 0
                ), timeout=10, description="tenant A backlog drain")
                sleep(.5)
                row_b = self.outbox_row(app_b, room_b)
                self.assertEqual((row_b["published"], row_b["attempts"], row_b["leased"]), (False, 0, False))
                self.assertEqual(sql(f"""
                    SELECT count(*) FROM outbox WHERE app='{app_b}'
                      AND published_at IS NULL AND attempt_count = 0;
                """), "1")
        finally:
            self.remove_seeded(app_a, room_a)
            self.remove_seeded(app_b, room_b)

        app = self.new_app()
        with self.disposable_worker(app=app, auto_remove=False) as (worker_name, _):
            stop = subprocess.run(
                ["docker", "stop", "-t", "12", worker_name],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(stop.returncode, 0, stop.stderr)
            exit_code = subprocess.check_output(
                ["docker", "inspect", "--format", "{{.State.ExitCode}}", worker_name],
                text=True, timeout=10,
            ).strip()
            self.assertEqual(exit_code, "0")

    def test_outbox_check_constraints_and_future_timestamp_stats(self):
        app = self.new_app()
        room = uuid.uuid4()
        try:
            self.seed_pending_event(app, room)
            event_id = sql(f"SELECT id FROM outbox WHERE app='{app}' AND conversation='{room}' AND seq=1;")
            probe = sql(f"""
                BEGIN;
                CREATE TEMP TABLE _constraint_probe(label text, outcome text) ON COMMIT DROP;
                DO $$
                DECLARE
                    outcome text;
                    state text;
                    constraint_name text;
                BEGIN
                    BEGIN
                        UPDATE outbox SET event_type='invalid.event' WHERE id='{event_id}';
                        RAISE EXCEPTION 'accepted';
                    EXCEPTION
                        WHEN check_violation THEN
                            GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE,
                                constraint_name = CONSTRAINT_NAME;
                            outcome := state || ':' || constraint_name;
                        WHEN raise_exception THEN outcome := 'accepted';
                    END;
                    INSERT INTO _constraint_probe VALUES ('outbox_valid_identifiers', outcome);

                    BEGIN
                        UPDATE outbox SET next_attempt_at='infinity' WHERE id='{event_id}';
                        RAISE EXCEPTION 'accepted';
                    EXCEPTION
                        WHEN check_violation THEN
                            GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE,
                                constraint_name = CONSTRAINT_NAME;
                            outcome := state || ':' || constraint_name;
                        WHEN raise_exception THEN outcome := 'accepted';
                    END;
                    INSERT INTO _constraint_probe VALUES ('outbox_finite_timestamps', outcome);

                    BEGIN
                        UPDATE outbox SET attempt_count=-1 WHERE id='{event_id}';
                        RAISE EXCEPTION 'accepted';
                    EXCEPTION
                        WHEN check_violation THEN
                            GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE,
                                constraint_name = CONSTRAINT_NAME;
                            outcome := state || ':' || constraint_name;
                        WHEN raise_exception THEN outcome := 'accepted';
                    END;
                    INSERT INTO _constraint_probe VALUES ('outbox_attempt_count_nonnegative', outcome);

                    BEGIN
                        UPDATE outbox SET published_at=statement_timestamp() WHERE id='{event_id}';
                        RAISE EXCEPTION 'accepted';
                    EXCEPTION
                        WHEN check_violation THEN
                            GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE,
                                constraint_name = CONSTRAINT_NAME;
                            outcome := state || ':' || constraint_name;
                        WHEN raise_exception THEN outcome := 'accepted';
                    END;
                    INSERT INTO _constraint_probe VALUES ('outbox_published_next_attempt', outcome);

                    BEGIN
                        UPDATE outbox SET lease_token=gen_random_uuid(), attempt_count=1
                        WHERE id='{event_id}';
                        RAISE EXCEPTION 'accepted';
                    EXCEPTION
                        WHEN check_violation THEN
                            GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE,
                                constraint_name = CONSTRAINT_NAME;
                            outcome := state || ':' || constraint_name;
                        WHEN raise_exception THEN outcome := 'accepted';
                    END;
                    INSERT INTO _constraint_probe VALUES ('outbox_lease_pair', outcome);

                    BEGIN
                        UPDATE outbox SET lease_token=gen_random_uuid(),
                            leased_until=statement_timestamp() + interval '1 hour'
                        WHERE id='{event_id}';
                        RAISE EXCEPTION 'accepted';
                    EXCEPTION
                        WHEN check_violation THEN
                            GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE,
                                constraint_name = CONSTRAINT_NAME;
                            outcome := state || ':' || constraint_name;
                        WHEN raise_exception THEN outcome := 'accepted';
                    END;
                    INSERT INTO _constraint_probe VALUES ('outbox_leased_state', outcome);
                END $$;
                SELECT label, outcome FROM _constraint_probe ORDER BY label;
                ROLLBACK;
            """).splitlines()
            expected = sorted((
                "outbox_attempt_count_nonnegative", "outbox_finite_timestamps", "outbox_lease_pair",
                "outbox_leased_state", "outbox_published_next_attempt", "outbox_valid_identifiers",
            ))
            self.assertEqual(probe, [f"{name}|23514:{name}" for name in expected])
        finally:
            self.remove_seeded(app, room)

        future_app = self.new_app()
        future_room = uuid.uuid4()
        try:
            self.seed_pending_event(
                future_app, future_room,
                created_at="statement_timestamp() + interval '10 minutes'",
                next_attempt_at="statement_timestamp() + interval '10 minutes'",
            )
            with self.disposable_worker(app=future_app, extra_env={"OUTBOX_POLL_INTERVAL": "20ms"}) as (
                _, worker_base,
            ):
                self.wait_metrics(worker_base, lambda metrics: (
                    metrics.get("messaging_outbox_backlog") == 1
                    and metrics.get("messaging_outbox_oldest_unpublished_age_seconds") == 0
                ), timeout=20, description="clamped future timestamp stats")
                sleep(.5)
                row = self.outbox_row(future_app, future_room)
                self.assertEqual((row["published"], row["attempts"]), (False, 0))
        finally:
            self.remove_seeded(future_app, future_room)


class LiveEdgeIntegrationTest(PostgresMessagingTests):
    @staticmethod
    def new_app():
        return f"edge-{uuid.uuid4().hex[:8]}"

    @staticmethod
    def cleanup_app(*apps):
        for app in apps:
            sql(f"""
                DELETE FROM outbox WHERE app='{app}';
                DELETE FROM invitations WHERE app='{app}';
                DELETE FROM messages WHERE app='{app}';
                DELETE FROM members WHERE app='{app}';
                DELETE FROM conversations WHERE app='{app}';
                DELETE FROM retired_provision_keys WHERE app='{app}';
            """)

    @staticmethod
    def token_for(app, kind, subject, scopes, ttl=None):
        command = [str(ROOT / ".local/devissuer"), "token", "-app", app]
        if ttl is not None:
            command.extend(["-ttl", ttl])
        command.extend([str(ROOT / ".local/issuer"), kind, subject, scopes])
        return subprocess.check_output(command, text=True).strip()

    def edge_client(self, base, app, kind, subject, scopes):
        credential = self.token_for(app, kind, subject, scopes)
        return Client(base, lambda: credential)

    @staticmethod
    def message_channel(app, room):
        return f"messaging:v1:app:{app}:conv:{room.lower()}"

    @staticmethod
    def hint_payload(app, room, seq, event_id=None):
        return json.dumps({
            "schema_version": 1,
            "event_id": event_id or str(uuid.uuid4()),
            "event_type": "message.created.v1",
            "app": app,
            "conversation_id": room.lower(),
            "seq": seq,
            "created_at": "2026-12-05T00:00:00.000000Z",
        }, separators=(",", ":"))

    @staticmethod
    def edge_http_base(ws_url):
        return ws_url.rsplit("/v1/ws", 1)[0].replace("ws://", "http://", 1)

    @staticmethod
    def published_port(name, container_port, timeout=15):
        deadline = monotonic() + timeout
        while True:
            try:
                mapping = subprocess.check_output(
                    ["docker", "port", name, container_port], text=True, timeout=10,
                    stderr=subprocess.DEVNULL,
                ).strip()
            except subprocess.CalledProcessError:
                mapping = ""
            if mapping:
                return int(mapping.rsplit(":", 1)[1])
            if monotonic() >= deadline:
                raise RuntimeError(f"no published port {container_port} for {name}")
            sleep(.05)

    @contextmanager
    def disposable_edge(self, app, *, extra_env=None, redis_user="testedge", redis_pw=None,
                        wait_ready=True):
        name = f"{os.environ['COMPOSE_PROJECT_NAME']}-edge-{uuid.uuid4().hex[:12]}"
        extra_env = dict(extra_env or {})
        password = redis_test_password() if redis_pw is None else redis_pw
        env = {
            **os.environ,
            "DATABASE_URL": scratch_database_url("messaging"),
            "APP_ID": app,
            "TOKEN_ISSUER": "local-dev",
            "PUBLIC_KEYS_FILE": "/public.json",
            "REDIS_URL": f"redis://{redis_user}:{quote(password, safe='')}@redis:6379/0",
            **extra_env,
        }
        command = COMPOSE + ["run", "-d", "--no-deps", "--name", name]
        for key in ("DATABASE_URL", "APP_ID", "TOKEN_ISSUER", "PUBLIC_KEYS_FILE", "REDIS_URL",
                    *extra_env):
            command.extend(["-e", key])
        command.extend([
            "-p", "127.0.0.1:0:8092", "-p", "127.0.0.1:0:8093", "edge",
        ])
        try:
            subprocess.run(
                command, env=env, check=True, capture_output=True, text=True, timeout=60,
            )
            ws_port = self.published_port(name, "8092/tcp")
            ops_port = self.published_port(name, "8093/tcp")
            ws_url = f"ws://127.0.0.1:{ws_port}/v1/ws"
            ops_base = f"http://127.0.0.1:{ops_port}"
            if wait_ready:
                wait_http(ops_base, "/readyz", 200, timeout=30)
            yield name, ws_url, ops_base
        finally:
            subprocess.run(
                ["docker", "rm", "-f", name], check=False, capture_output=True, timeout=15,
            )

    @staticmethod
    def raw_http(base, method, path, headers=(), body=None):
        parts = urlsplit(base)
        connection = http.client.HTTPConnection(parts.hostname, parts.port, timeout=5)
        try:
            connection.putrequest(method, path, skip_accept_encoding=True)
            for name, value in headers:
                connection.putheader(name, value)
            if body is not None:
                connection.putheader("Content-Length", str(len(body)))
            connection.endheaders(body)
            response = connection.getresponse()
            payload = response.read()
            return (
                response.status,
                {name.lower(): value for name, value in response.getheaders()},
                payload,
            )
        finally:
            connection.close()

    def assert_rejected_http(self, base, method, path, status, *, headers=(), error=None):
        code, response_headers, body = self.raw_http(base, method, path, headers=headers)
        self.assertEqual(code, status, body[:300])
        self.assertEqual(response_headers.get("cache-control"), "no-store")
        if error is not None:
            self.assertEqual(json.loads(body), {"error": error})
        return response_headers

    def assert_ws_close(self, connection, code, reason, timeout=10):
        try:
            raw = connection.recv_text(timeout=timeout)
        except WebSocketClosed as error:
            self.assertEqual((error.code, error.reason), (code, reason))
            return
        except WebSocketError as error:
            self.fail(f"expected websocket close {code} {reason!r}, got transport error: {error}")
        self.fail(f"expected websocket close {code} {reason!r}, got frame {raw[:200]!r}")

    @staticmethod
    def close_or_drop(connection, timeout=15):
        try:
            raw = connection.recv_text(timeout=timeout)
        except WebSocketClosed as error:
            return error.code
        except WebSocketError:
            return None
        raise AssertionError(f"expected a close or transport drop, got frame {raw[:200]!r}")

    @staticmethod
    def drain_to_close(connection, timeout=10):
        deadline = monotonic() + timeout
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise AssertionError("socket did not close before the drain deadline")
            try:
                connection.recv_text(timeout=remaining)
            except WebSocketClosed as error:
                return error.code
            except WebSocketError:
                return None

    def open_authed(self, ws_url, credential, room, *, headers=(), origin=None):
        ws = WebSocketConnection.connect(
            ws_url, headers=headers, origin=origin, timeout=5,
        )
        try:
            ws.send_text(json.dumps({
                "type": "auth", "credential": credential, "conversation_id": room,
            }, separators=(",", ":")))
            while True:
                data = json.loads(ws.recv_text(timeout=5))
                if data == {"type": "ready"}:
                    return ws
                raise WebSocketError(f"unexpected pre-ready frame: {data!r}")
        except BaseException:
            ws.close()
            raise

    def assert_auth_close(self, ws_url, credential, room, code, reason, timeout=10):
        ws = WebSocketConnection.connect(ws_url, timeout=5)
        try:
            ws.send_text(json.dumps({
                "type": "auth", "credential": credential, "conversation_id": room,
            }, separators=(",", ":")))
            self.assert_ws_close(ws, code, reason, timeout=timeout)
        finally:
            ws.close()

    def assert_frame_close(self, ws_url, payload, code, reason, *, binary=False, timeout=10):
        ws = WebSocketConnection.connect(ws_url, timeout=5)
        try:
            if binary:
                ws.send_binary(payload)
            else:
                ws.send_text(payload)
            self.assert_ws_close(ws, code, reason, timeout=timeout)
        finally:
            ws.close()

    def recv_edge_hint(self, subscription, timeout=10):
        raw = subscription.ws.recv_text(timeout=timeout)
        data = json.loads(raw)
        self.assertIsInstance(data, dict)
        self.assertEqual(data.get("type"), "hint")
        self.assertEqual(set(data), {"type", "hint"})
        hint = data["hint"]
        self.assertEqual(set(hint), HINT_FIELDS)
        self.assertEqual(hint["schema_version"], 1)
        self.assertEqual(hint["event_type"], "message.created.v1")
        self.assertRegex(hint["event_id"], r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
        self.assertRegex(hint["created_at"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")
        return hint, raw

    def assert_edge_hint(self, subscription, *, app, room, seq, timeout=10):
        hint, raw = self.recv_edge_hint(subscription, timeout=timeout)
        self.assertEqual(hint["app"], app)
        self.assertEqual(hint["conversation_id"], room.lower())
        self.assertEqual(hint["seq"], seq)
        return hint, raw

    def redis_publish_as_testsub(self, channel, payload):
        result = self.redis_cli(
            "PUBLISH", channel, payload, auth=redis_test_password(), user="testsub",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return int(result.stdout.strip() or "0")

    @staticmethod
    def redis_quote(value):
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'

    def redis_publish_batch_as_testsub(self, channel, payloads):
        payloads = list(payloads)
        self.assertTrue(payloads)
        env = {**os.environ, "REDISCLI_AUTH": redis_test_password()}
        stdin = "".join(
            f"PUBLISH {self.redis_quote(channel)} {self.redis_quote(payload)}\n"
            for payload in payloads
        )
        result = subprocess.run(
            COMPOSE + ["exec", "-T", "-e", "REDISCLI_AUTH", "redis",
                       "redis-cli", "--user", "testsub", "--raw"],
            env=env, input=stdin, capture_output=True, text=True, timeout=60,
        )
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        for error in ("NOPERM", "NOAUTH", "WRONGPASS", "ERR"):
            self.assertNotIn(error, output)
        replies = [line for line in result.stdout.splitlines() if line.strip()]
        self.assertEqual(len(replies), len(payloads), output)
        return output

    def redis_subscribe_probe(self, user, password, channel, timeout=5):
        env = {**os.environ, "REDISCLI_AUTH": password}
        result = subprocess.run(
            COMPOSE + [
                "exec", "-T", "-e", "REDISCLI_AUTH", "redis", "sh", "-c",
                'exec timeout 1 redis-cli --user "$1" --raw SUBSCRIBE "$2"', "_", user, channel,
            ],
            env=env, capture_output=True, text=True, timeout=timeout,
        )
        return result.stdout + result.stderr

    def test_edge_live_delivery_two_identities_direct_group_role_change_and_privacy(self):
        app = self.new_app()
        try:
            with self.disposable_api(app=app) as base, self.disposable_worker(
                app=app, extra_env={"OUTBOX_POLL_INTERVAL": "50ms"},
            ) as (_, _worker), self.disposable_edge(
                app=app, extra_env={"WS_REVALIDATION_INTERVAL": "400ms"},
            ) as (edge_name, ws_url, ops_base):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                management = self.app_client(base, app, "service", "management", "members:write")
                alice = self.app_client(base, app, "human", "alice", "join send history")
                bot = self.app_client(base, app, "agent", "bot", "join send history")
                group = provisioner.provision("group", [
                    dict(kind="human", sub="alice", role="manager"),
                    dict(kind="agent", sub="bot"),
                    dict(kind="human", sub="carol", role="manager"),
                ])
                direct = provisioner.provision("direct", [
                    dict(kind="human", sub="alice"), dict(kind="agent", sub="bot"),
                ])

                inspected = json.loads(subprocess.check_output(
                    ["docker", "inspect", edge_name], text=True, timeout=10,
                ))[0]
                self.assertTrue(inspected["HostConfig"]["ReadonlyRootfs"])
                self.assertIn("ALL", inspected["HostConfig"]["CapDrop"])
                self.assertIn("no-new-privileges:true", inspected["HostConfig"]["SecurityOpt"])

                with ExitStack() as stack:
                    alice_group = stack.enter_context(
                        LiveSubscription.open(ws_url, alice.token(), group, timeout=10))
                    bot_group = stack.enter_context(
                        LiveSubscription.open(ws_url, bot.token(), group, timeout=10))
                    alice_direct = stack.enter_context(
                        LiveSubscription.open(ws_url, alice.token(), direct, timeout=10))
                    bot_direct = stack.enter_context(
                        LiveSubscription.open(ws_url, bot.token(), direct, timeout=10))

                    group_body = "group-secret-" + uuid.uuid4().hex
                    group_key = "group-key-" + uuid.uuid4().hex
                    group_message = bot.send(group, group_key, group_body)
                    alice_hint, alice_raw = self.assert_edge_hint(
                        alice_group, app=app, room=group, seq=1)
                    bot_hint, bot_raw = self.assert_edge_hint(
                        bot_group, app=app, room=group, seq=1)
                    group_row = self.wait_outbox(
                        app, group, lambda value: value["published"], timeout=30, seq=1,
                        description="group hint publication",
                    )

                    direct_body = "direct-secret-" + uuid.uuid4().hex
                    direct_key = "direct-key-" + uuid.uuid4().hex
                    direct_message = alice.send(direct, direct_key, direct_body)
                    direct_alice_hint, direct_alice_raw = self.assert_edge_hint(
                        alice_direct, app=app, room=direct, seq=1)
                    direct_bot_hint, direct_bot_raw = self.assert_edge_hint(
                        bot_direct, app=app, room=direct, seq=1)
                    direct_row = self.wait_outbox(
                        app, direct, lambda value: value["published"], timeout=30, seq=1,
                        description="direct hint publication",
                    )

                    for hint, raw, row in (
                        (alice_hint, alice_raw, group_row),
                        (bot_hint, bot_raw, group_row),
                        (direct_alice_hint, direct_alice_raw, direct_row),
                        (direct_bot_hint, direct_bot_raw, direct_row),
                    ):
                        self.assertEqual(hint["event_id"], row["id"].lower())
                        for forbidden in (
                            group_body, group_key, direct_body, direct_key,
                            group_message["id"], direct_message["id"],
                            "human:alice", "agent:bot", "sender", "client_key",
                            "lease_token", alice.token(), bot.token(),
                        ):
                            self.assertNotIn(forbidden, raw)
                    self.assertEqual(alice_hint["event_id"], bot_hint["event_id"])
                    self.assertEqual(direct_alice_hint["event_id"], direct_bot_hint["event_id"])
                    self.assertEqual(group_message["seq"], 1)
                    self.assertEqual(direct_message["seq"], 1)

                    # A role change keeps the socket open: only membership and expiry gate it.
                    management.set_member_role(group, kind="human", sub="alice", role="member")
                    self.assertEqual(self.roles(group, app=app), {
                        "human:alice": "member", "human:carol": "manager",
                        "agent:bot": "member",
                    })
                    group_second_body = "group-second-" + uuid.uuid4().hex
                    group_second = bot.send(group, "group-key-" + uuid.uuid4().hex, group_second_body)
                    alice_second, _ = self.assert_edge_hint(alice_group, app=app, room=group, seq=2)
                    bot_second, _ = self.assert_edge_hint(bot_group, app=app, room=group, seq=2)
                    second_row = self.wait_outbox(
                        app, group, lambda value: value["published"], timeout=30, seq=2,
                        description="second group hint publication",
                    )
                    self.assertEqual(alice_second["event_id"], second_row["id"].lower())
                    self.assertEqual(bot_second["event_id"], second_row["id"].lower())

                    self.assertEqual(alice.history(group), [group_message, group_second])
                    self.assertEqual(bot.history(group), [group_message, group_second])
                    self.assertEqual(alice.history(direct), [direct_message])
                    self.assertEqual(bot.history(direct), [direct_message])

                for path in ("/healthz", "/readyz", "/metrics"):
                    status, headers = self.http_status_headers(ops_base, path)
                    self.assertEqual(status, 200, path)
                    self.assertEqual(headers.get("Cache-Control"), "no-store", path)
                status, headers, metrics = parse_metrics(ops_base)
                self.assertEqual(status, 200)
                self.assertEqual(headers.get("Cache-Control"), "no-store")
                self.assertEqual(set(metrics), set(EDGE_METRICS))
                with urlopen(ops_base + "/metrics", timeout=5) as response:
                    metric_body = response.read().decode("utf-8")
                sample_names = [
                    line.split(" ", 1)[0] for line in metric_body.splitlines()
                    if line and not line.startswith("#")
                ]
                self.assertEqual(sorted(sample_names), sorted(EDGE_METRICS))
                for sample in sample_names:
                    if "{" in sample:
                        # Only fixed, low-cardinality F3.2 labels are permitted.
                        self.assertTrue(
                            sample.startswith((
                                "messaging_ws_hint_write_duration_seconds_bucket{le=\"",
                                "messaging_ws_revalidation_duration_seconds_",
                                "messaging_db_pool_",
                            )),
                            f"unexpected labelled edge metric: {sample}",
                        )

                logs = subprocess.check_output(
                    ["docker", "logs", edge_name], stderr=subprocess.STDOUT, text=True, timeout=10,
                )
                forbidden = (
                    ("app", app), ("group", group), ("direct", direct),
                    ("group_lower", group.lower()), ("direct_lower", direct.lower()),
                    ("group_msg_id", group_message["id"]), ("group_second_id", group_second["id"]),
                    ("direct_msg_id", direct_message["id"]),
                    ("group_outbox_id", group_row["id"]), ("second_outbox_id", second_row["id"]),
                    ("direct_outbox_id", direct_row["id"]),
                    ("group_body", group_body), ("group_second_body", group_second_body),
                    ("direct_body", direct_body), ("group_key", group_key), ("direct_key", direct_key),
                    ("alice_token", alice.token()), ("bot_token", bot.token()),
                    ("alice_principal", "human:alice"), ("bot_principal", "agent:bot"),
                    ("alice_sub", "alice"), ("bot_sub", "bot"),
                    ("messaging_password", messaging_password()), ("redis_password", redis_password()),
                    ("redis_test_password", redis_test_password()),
                    ("edge_redis_password", edge_redis_password()),
                    ("group_channel", self.message_channel(app, group)),
                    ("direct_channel", self.message_channel(app, direct)),
                )
                for label, value in forbidden:
                    self.assertFalse(value in metric_body, f"edge /metrics leaked {label}")
                    self.assertFalse(value in logs, f"edge logs leaked {label}")
        finally:
            self.cleanup_app(app)

    def test_edge_admission_framing_origin_and_uniform_4403_oracle(self):
        app = self.new_app()
        other_app = f"edgeother-{uuid.uuid4().hex[:8]}"
        try:
            with self.disposable_api(app=app) as base, self.disposable_edge(
                app=app, extra_env={"WS_ADMISSION_TIMEOUT": "400ms"},
            ) as (_, ws_url, ops_base):
                http_base = self.edge_http_base(ws_url)
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                alice = self.app_client(base, app, "human", "alice", "join send history")
                outsider = self.app_client(base, app, "human", "outsider", "join history")
                alice_ref = dict(kind="human", sub="alice")
                group = provisioner.provision("group", [alice_ref])
                open_group = provisioner.provision(
                    "group", [alice_ref], visibility="public", admission="open")
                direct = provisioner.provision("direct", [
                    alice_ref, dict(kind="agent", sub="peer"),
                ])
                expired_started = monotonic()
                expired_token = self.token_for(app, "human", "alice", "history", ttl="1ms")
                wrong_app_token = self.token_for(other_app, "human", "alice", "history")

                self.assert_rejected_http(
                    http_base, "GET", "/v1/unknown", 404, error="not_found")
                headers = self.assert_rejected_http(
                    http_base, "POST", "/v1/ws", 405, error="method_not_allowed")
                self.assertEqual(headers.get("allow"), "GET")
                # Use full WebSocket Upgrade requests so the query/header guards
                # themselves reject with 400 (not the generic non-upgrade check).
                for target, hdrs in (
                    (ws_url + "?token=secret", None),
                    (ws_url + "?", None),
                    (ws_url, {"Authorization": "Bearer foo"}),
                    (ws_url, {"Sec-WebSocket-Protocol": "messaging"}),
                ):
                    with self.assertRaises(WebSocketError) as raised:
                        WebSocketConnection.connect(target, headers=hdrs, timeout=5)
                    self.assertEqual(raised.exception.status, 400)
                    self.assertEqual(raised.exception.headers.get("cache-control"), "no-store")
                    self.assertEqual(json.loads(raised.exception.body.decode("utf-8")),
                                     {"error": "invalid_request"})
                with self.assertRaises(WebSocketError) as raised:
                    WebSocketConnection.connect(
                        ws_url, origin="https://app.example.test", timeout=5)
                self.assertEqual(raised.exception.status, 403)
                self.assertEqual(raised.exception.headers.get("cache-control"), "no-store")
                self.assertEqual(json.loads(raised.exception.body.decode("utf-8")),
                                 {"error": "forbidden"})

                # An absent Origin and a Cookie are both accepted; auth still succeeds.
                self.open_authed(ws_url, alice.token(), group).close()
                self.open_authed(
                    ws_url, alice.token(), group, headers=(("Cookie", "session=abc"),),
                ).close()

                with self.disposable_edge(app=app, extra_env={
                    "WS_ADMISSION_TIMEOUT": "400ms",
                    "WS_ALLOWED_ORIGINS": "https://app.example.test",
                }) as (_, origin_ws, _):
                    origin_base = self.edge_http_base(origin_ws)
                    self.open_authed(
                        origin_ws, alice.token(), group, origin="https://app.example.test",
                    ).close()
                    for origin in ("https://evil.example.test", "null", ""):
                        self.assert_rejected_http(
                            origin_base, "GET", "/v1/ws", 403,
                            headers=(("Origin", origin),), error="forbidden")
                    self.assert_rejected_http(
                        origin_base, "GET", "/v1/ws", 403,
                        headers=(
                            ("Origin", "https://app.example.test"),
                            ("Origin", "https://evil.example.test"),
                        ), error="forbidden")

                self.assert_frame_close(
                    ws_url, "x" * 4097, 4408, "invalid client frame")
                self.assert_frame_close(
                    ws_url, b"\x00\x01", 4408, "invalid client frame", binary=True)
                duplicate = (
                    '{"type":"auth","credential":"%s","credential":"x","conversation_id":"%s"}'
                    % (alice.token(), group)
                )
                self.assert_frame_close(
                    ws_url, duplicate, 4408, "invalid client frame")
                extra = (
                    '{"type":"auth","credential":"%s","conversation_id":"%s","app":"%s"}'
                    % (alice.token(), group, app)
                )
                self.assert_frame_close(ws_url, extra, 4408, "invalid client frame")
                non_uuid = (
                    '{"type":"auth","credential":"%s","conversation_id":"not-a-uuid"}'
                    % alice.token()
                )
                self.assert_frame_close(ws_url, non_uuid, 4408, "invalid client frame")
                valid_auth = (
                    '{"type":"auth","credential":"%s","conversation_id":"%s"}'
                    % (alice.token(), group)
                )
                self.assert_frame_close(
                    ws_url, valid_auth + " {}", 4408, "invalid client frame")

                silent = WebSocketConnection.connect(ws_url, timeout=5)
                try:
                    self.assert_ws_close(silent, 4408, "admission timeout", timeout=10)
                finally:
                    silent.close()

                ready_subscription = LiveSubscription.open(ws_url, alice.token(), group)
                try:
                    ready_subscription.ws.send_text(valid_auth)
                    self.assert_ws_close(
                        ready_subscription.ws, 4408, "invalid client frame", timeout=10)
                finally:
                    ready_subscription.close()

                self.assert_auth_close(
                    ws_url, "not-a-jwt", group, 4401, "authentication failed")
                self.assert_auth_close(
                    ws_url, wrong_app_token, group, 4401, "authentication failed")
                sleep(max(0.0, 5.3 - (monotonic() - expired_started)))
                self.assert_auth_close(
                    ws_url, expired_token, group, 4401, "authentication failed")

                self.assert_auth_close(
                    ws_url, self.token_for(app, "human", "alice", "send"),
                    group, 4403, "not authorized")
                for room in (group, open_group, direct, str(uuid.uuid4())):
                    self.assert_auth_close(
                        ws_url, outsider.token(), room, 4403, "not authorized")
                with self.disposable_api(app=other_app) as other_base:
                    other_provisioner = self.app_client(
                        other_base, other_app, "service", "adapter", "provision")
                    cross_app = other_provisioner.provision("group", [alice_ref])
                    self.assert_auth_close(
                        ws_url, alice.token(), cross_app, 4403, "not authorized")

                metrics = self.wait_metrics(
                    ops_base,
                    lambda values: (
                        values.get("messaging_ws_connections_active") == 0
                        and values.get("messaging_ws_admission_failures_total", 0) >= 16
                    ),
                    timeout=15, description="edge admission accounting",
                )
                self.assertGreaterEqual(metrics.get("messaging_ws_admissions_total", 0), 3)
        finally:
            self.cleanup_app(app, other_app)

    def test_edge_live_revocation_dispatch_idle_sweep_and_open_rejoin(self):
        app = self.new_app()
        try:
            with self.disposable_api(app=app) as base, self.disposable_worker(
                app=app, extra_env={"OUTBOX_POLL_INTERVAL": "50ms"},
            ) as (_, _worker):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                management = self.app_client(base, app, "service", "management", "members:write")
                keeper = self.app_client(base, app, "human", "keeper", "join send history")
                removed = self.app_client(base, app, "human", "removed", "join history")
                leaver = self.app_client(base, app, "human", "leaver", "join leave history")
                idle = self.app_client(base, app, "human", "idle-victim", "join history")
                group = provisioner.provision("group", [
                    dict(kind="human", sub="keeper"), dict(kind="human", sub="removed"),
                    dict(kind="human", sub="leaver"), dict(kind="human", sub="idle-victim"),
                ])

                # Subcase A: long sweep interval (60s) proves per-dispatch revalidation
                # (not idle sweep) closes removed/leaver sockets on the next published hint.
                with self.disposable_edge(
                    app=app, extra_env={"WS_REVALIDATION_INTERVAL": "60s"},
                ) as (_, dispatch_ws, dispatch_ops), ExitStack() as stack:
                    keeper_sub = stack.enter_context(
                        LiveSubscription.open(dispatch_ws, keeper.token(), group))
                    removed_sub = stack.enter_context(
                        LiveSubscription.open(dispatch_ws, removed.token(), group))
                    leaver_sub = stack.enter_context(
                        LiveSubscription.open(dispatch_ws, leaver.token(), group))
                    self.wait_metrics(
                        dispatch_ops,
                        lambda values: values.get("messaging_ws_connections_active") == 3,
                        timeout=10, description="three active sockets before revocation",
                    )

                    management.remove_member(group, kind="human", sub="removed")
                    leaver.leave(group)
                    sleep(0.25)
                    # With a 60s sweep and no published hints yet, all 3 stay subscribed.
                    _, _, before_send = parse_metrics(dispatch_ops)
                    self.assertEqual(before_send.get("messaging_ws_connections_active"), 3)
                    self.assertEqual(before_send.get("messaging_ws_revocation_closes_total"), 0)

                    message = keeper.send(group, "revoked-1", "after revocation")
                    self.assert_edge_hint(keeper_sub, app=app, room=group, seq=1)
                    self.assert_ws_close(removed_sub.ws, 4403, "not authorized", timeout=10)
                    self.assert_ws_close(leaver_sub.ws, 4403, "not authorized", timeout=10)
                    self.assertEqual(keeper.history(group), [message])
                    self.wait_metrics(
                        dispatch_ops,
                        lambda values: (
                            values.get("messaging_ws_revocation_closes_total", 0) == 2
                            and values.get("messaging_ws_revalidations_total", 0) >= 3
                            and values.get("messaging_ws_connections_active") == 1
                        ),
                        timeout=10, description="per-dispatch revocation counters",
                    )

                # Subcase B & C: short sweep interval (400ms) proves idle sweep revocation
                # with zero new messages and open-group immediate rejoin catch-up.
                with self.disposable_edge(
                    app=app, extra_env={"WS_REVALIDATION_INTERVAL": "400ms"},
                ) as (_, ws_url, ops_base):
                    idle_sub = LiveSubscription.open(ws_url, idle.token(), group)
                    try:
                        management.remove_member(group, kind="human", sub="idle-victim")
                        self.assert_ws_close(idle_sub.ws, 4403, "not authorized", timeout=10)
                        self.wait_metrics(
                            ops_base,
                            lambda values: (
                                values.get("messaging_ws_revocation_closes_total", 0) >= 1
                                and values.get("messaging_ws_revalidations_total", 0) >= 1
                            ),
                            timeout=10, description="idle sweep revocation counters",
                        )
                    finally:
                        idle_sub.close()

                    rejoiner = self.app_client(base, app, "human", "rejoiner", "join leave send history")
                    keeper_two = self.app_client(base, app, "human", "keeper-two", "join send history")
                    open_room = provisioner.provision(
                        "group", [dict(kind="human", sub="rejoiner"),
                                  dict(kind="human", sub="keeper-two")],
                        visibility="public", admission="open",
                    )
                    rejoining = LiveSubscription.open(ws_url, rejoiner.token(), open_room)
                    try:
                        rejoiner.leave(open_room)
                        self.assert_ws_close(rejoining.ws, 4403, "not authorized", timeout=10)
                    finally:
                        rejoining.close()
                    missed = keeper_two.send(open_room, "rejoin-1", "while away")
                    rejoiner.join(open_room)
                    syncer = RoomSyncer(rejoiner, ws_url, open_room, cursor=0, timeout=10)
                    with syncer:
                        syncer.wait_for_seq(1, timeout=10)
                        self.assertEqual([value["seq"] for value in syncer.messages], [1])
                        live = keeper_two.send(open_room, "rejoin-2", "after rejoin")
                        syncer.wait_for_seq(2, timeout=10)
                        self.assertEqual([value["seq"] for value in syncer.messages], [1, 2])
                        self.assertEqual(syncer.messages, [missed, live])
        finally:
            self.cleanup_app(app)

    def test_edge_token_expiry_renewal_and_missed_hint_catchup(self):
        app = self.new_app()
        try:
            with self.disposable_api(app=app) as base, self.disposable_worker(
                app=app, extra_env={"OUTBOX_POLL_INTERVAL": "50ms"},
            ) as (_, _worker), self.disposable_edge(
                app=app, extra_env={"WS_REVALIDATION_INTERVAL": "400ms"},
            ) as (_, ws_url, ops_base):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                sender = self.app_client(base, app, "human", "sender", "join send history")
                room = provisioner.provision("group", [
                    dict(kind="human", sub="reader"), dict(kind="human", sub="sender"),
                ])
                short_token = self.token_for(app, "human", "reader", "history", ttl="2s")
                state = {"token": short_token, "renewed": False}

                def renewable_token():
                    return state["token"]

                reader = Client(base, renewable_token)
                syncer = RoomSyncer(
                    reader, ws_url, room, token_provider=renewable_token,
                    cursor=0, backoff_base=0.1, backoff_max=0.25, timeout=10,
                )
                with syncer:
                    first = sender.send(room, "expiry-1", "before expiry")
                    syncer.wait_for_seq(1, timeout=10, reconnect=False)
                    self.assertEqual(syncer.messages, [first])
                    started = monotonic()
                    self.wait_until(
                        "short token socket 4401 expiry",
                        lambda: (
                            isinstance(syncer._terminal, WebSocketClosed)
                            and syncer._terminal.code == 4401
                            and syncer._terminal.reason == "authentication failed"
                        ),
                        timeout=15,
                    )
                    self.assertLess(monotonic() - started, 12)
                    self.wait_metrics(
                        ops_base,
                        lambda values: values.get("messaging_ws_connections_active") == 0,
                        timeout=10, description="expired connection closed",
                    )
                    _, _, metrics = parse_metrics(ops_base)
                    self.assertEqual(metrics.get("messaging_ws_revocation_closes_total"), 0)

                    # Commit & publish message 2 while the expired socket is down so
                    # its live hint is genuinely missed and must come from HTTP history.
                    missed = sender.send(room, "expiry-2", "while disconnected")
                    self.wait_outbox(
                        app, room, lambda value: value["published"], seq=2, timeout=15,
                        description="message 2 outbox published while reader disconnected",
                    )
                    state["token"] = self.token_for(app, "human", "reader", "history", ttl="5m")
                    state["renewed"] = True
                    syncer.wait_for_seq(2, timeout=15, reconnect=True)
                    self.assertEqual(syncer.messages, [first, missed])
                    live = sender.send(room, "expiry-3", "after renewal")
                    syncer.wait_for_seq(3, timeout=10, reconnect=False)
                    self.assertGreaterEqual(syncer.max_hint_seq, 3)
                    self.assertEqual(syncer.messages, [first, missed, live])
        finally:
            self.cleanup_app(app)

    def test_edge_duplicate_out_of_order_and_hint_before_ack(self):
        app = self.new_app()
        try:
            with self.disposable_api(app=app) as base, self.disposable_edge(
                app=app,
            ) as (_, ws_url, ops_base):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                writer = self.app_client(base, app, "human", "writer", "send history")
                reader = self.app_client(base, app, "human", "reader", "send history")
                other = self.app_client(base, app, "human", "other", "send history")
                room = provisioner.provision("group", [
                    dict(kind="human", sub="writer"), dict(kind="human", sub="reader"),
                    dict(kind="human", sub="other"),
                ])
                channel = self.message_channel(app, room)
                first = writer.send(room, "dedup-1", "one")
                second = writer.send(room, "dedup-2", "two")

                hint_one = self.hint_payload(app, room, 1)
                hint_two = self.hint_payload(app, room, 2)
                subscription = LiveSubscription.open(ws_url, reader.token(), room)
                try:
                    self.redis_publish_as_testsub(channel, hint_one)
                    self.redis_publish_as_testsub(channel, hint_one)
                    self.redis_publish_as_testsub(channel, hint_two)
                    received = [
                        self.assert_edge_hint(subscription, app=app, room=room, seq=seq)[0]
                        for seq in (1, 2)
                    ]
                    self.assertEqual([hint["seq"] for hint in received], [1, 2])
                    with self.assertRaises(TimeoutError):
                        subscription.ws.recv_text(timeout=0.5)
                    self.wait_metrics(
                        ops_base,
                        lambda values: values.get("messaging_ws_hints_sent_total") == 2,
                        timeout=10, description="edge duplicate suppression",
                    )
                finally:
                    subscription.close()

                # Out-of-order hints on a fresh room: start syncer BEFORE committing
                # messages 1..3 so initial history is empty and hint seq=3 alone triggers
                # contiguous catch-up of [1, 2, 3], followed by stale out-of-order seq=2.
                ooo_room = provisioner.provision("group", [
                    dict(kind="human", sub="writer"), dict(kind="human", sub="reader"),
                    dict(kind="human", sub="other"),
                ])
                ooo_channel = self.message_channel(app, ooo_room)
                syncer = RoomSyncer(reader, ws_url, ooo_room, cursor=0, timeout=10)
                with syncer:
                    self.assertEqual(syncer.cursor, 0)
                    m1 = writer.send(ooo_room, "ooo-1", "one")
                    m2 = writer.send(ooo_room, "ooo-2", "two")
                    m3 = writer.send(ooo_room, "ooo-3", "three")
                    self.redis_publish_as_testsub(ooo_channel, self.hint_payload(app, ooo_room, 3))
                    self.redis_publish_as_testsub(ooo_channel, self.hint_payload(app, ooo_room, 2))
                    syncer.wait_for_seq(3, timeout=10, reconnect=False)
                    self.assertGreaterEqual(syncer.max_hint_seq, 3)
                    self.assertEqual([value["seq"] for value in syncer.messages], [1, 2, 3])
                    self.assertEqual(
                        [value["id"] for value in syncer.messages],
                        [m1["id"], m2["id"], m3["id"]],
                    )
                    self.assertEqual(syncer.cursor, 3)

                    # Real hint-before-ACK ordering: send m4 on a background thread
                    # while holding its return until the live hint already advances syncer
                    # to seq=4; delivering the delayed HTTP ACK afterwards must not duplicate.
                    ack_gate = threading.Event()
                    ack_holder = {}

                    def delayed_send():
                        ack_holder["msg"] = reader.send(ooo_room, "ack-4", "four")
                        ack_gate.wait(timeout=10)

                    sender_thread = threading.Thread(target=delayed_send, daemon=True)
                    sender_thread.start()
                    self.wait_until(
                        "seq 4 committed before HTTP ACK delivery",
                        lambda: "msg" in ack_holder,
                        timeout=10,
                    )
                    self.redis_publish_as_testsub(ooo_channel, self.hint_payload(app, ooo_room, 4))
                    syncer.wait_for_seq(4, timeout=10, reconnect=False)
                    self.assertEqual(syncer.cursor, 4)
                    ack_gate.set()
                    sender_thread.join(timeout=5)
                    m4 = ack_holder["msg"]
                    self.assertFalse(syncer.record_sent_message(m4))

                    # Concurrent sender takes seq=5 before self's seq=6 ACK arrives:
                    # record_sent_message(m6) must fill seq=5 via HTTP before advancing to 6.
                    m5 = other.send(ooo_room, "ack-5", "five")
                    m6 = reader.send(ooo_room, "ack-6", "six")
                    self.assertTrue(syncer.record_sent_message(m6))
                    self.assertEqual(
                        [value["seq"] for value in syncer.messages], [1, 2, 3, 4, 5, 6])
                    self.assertEqual(
                        [value["id"] for value in syncer.messages],
                        [m1["id"], m2["id"], m3["id"], m4["id"], m5["id"], m6["id"]],
                    )
                    self.assertEqual(len({value["id"] for value in syncer.messages}), 6)
        finally:
            self.cleanup_app(app)

    def test_edge_slow_consumer_4409_connection_cap_4429_and_resync(self):
        app = self.new_app()
        overrides = {
            "WS_MAX_CONNECTIONS": "2", "WS_MAX_PENDING_ADMISSIONS": "2",
            "WS_MAX_QUEUE_HINTS": "2", "WS_MAX_QUEUE_BYTES": "512",
            "WS_WRITE_TIMEOUT": "400ms",
        }
        try:
            with self.disposable_api(app=app) as base, self.disposable_edge(
                app=app, extra_env=overrides,
            ) as (_, ws_url, ops_base):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                reader = self.app_client(base, app, "human", "reader", "send history")
                writer = self.app_client(base, app, "human", "writer", "send history")
                quiet_room = provisioner.provision("group", [
                    dict(kind="human", sub="reader"), dict(kind="human", sub="writer"),
                ])
                room = provisioner.provision("group", [
                    dict(kind="human", sub="reader"), dict(kind="human", sub="writer"),
                ])
                messages = [
                    writer.send(room, f"slow-{index}", f"slow body {index}")
                    for index in range(1, 6)
                ]

                with ExitStack() as stack:
                    stack.enter_context(LiveSubscription.open(ws_url, reader.token(), quiet_room))
                    second = stack.enter_context(
                        LiveSubscription.open(ws_url, reader.token(), quiet_room))
                    over_capacity = WebSocketConnection.connect(ws_url, timeout=5)
                    try:
                        try:
                            over_capacity.send_text(json.dumps({
                                "type": "auth", "credential": reader.token(),
                                "conversation_id": quiet_room,
                            }, separators=(",", ":")))
                        except WebSocketError:
                            pass
                        self.assert_ws_close(
                            over_capacity, 4429, "connection limit reached", timeout=10)
                    finally:
                        over_capacity.close()
                    second.close()
                    self.wait_metrics(
                        ops_base,
                        lambda values: values.get("messaging_ws_connections_active") == 1,
                        timeout=10, description="connection cap release",
                    )

                    stalled = LiveSubscription.open(
                        ws_url, reader.token(), room, rcvbuf=4096, timeout=10)
                    try:
                        channel = self.message_channel(app, room)
                        published = 0
                        while published < 400:
                            batch = [
                                self.hint_payload(app, room, (published + offset) % 5 + 1)
                                for offset in range(25)
                            ]
                            self.redis_publish_batch_as_testsub(channel, batch)
                            published += len(batch)
                            sleep(.05)
                            _, _, metrics = parse_metrics(ops_base)
                            if metrics.get("messaging_ws_slow_consumer_closes_total", 0) >= 1:
                                break
                        self.wait_metrics(
                            ops_base,
                            lambda values: values.get(
                                "messaging_ws_slow_consumer_closes_total", 0) >= 1,
                            timeout=10, description="slow consumer close",
                        )
                        code = self.drain_to_close(stalled.ws, timeout=10)
                        self.assertIn(code, (4409, None))
                    finally:
                        stalled.close()

                    syncer = RoomSyncer(reader, ws_url, room, cursor=0, timeout=10)
                    with syncer:
                        syncer.wait_for_seq(5, timeout=15)
                        self.assertEqual(
                            [value["seq"] for value in syncer.messages], [1, 2, 3, 4, 5])
                        self.assertEqual(syncer.messages, messages)
        finally:
            self.cleanup_app(app)

    def test_edge_redis_acl_broker_outage_api_independence_and_graceful_drain(self):
        app = self.new_app()
        demo_channel = "messaging:v1:app:demo:conv:00000000-0000-0000-0000-000000000000"
        other_channel = "messaging:v1:app:other:conv:00000000-0000-0000-0000-000000000000"
        password = edge_redis_password()
        try:
            result = self.redis_cli("PING", auth=password, user="edge")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("PONG", result.stdout)
            result = self.redis_cli(
                "PUBLISH", demo_channel, "x", auth=password, user="edge")
            self.assertIn("NOPERM", result.stdout + result.stderr)
            allowed = self.redis_subscribe_probe("edge", password, demo_channel)
            self.assertIn("subscribe", allowed)
            self.assertIn(demo_channel, allowed)
            denied = self.redis_subscribe_probe("edge", password, other_channel)
            self.assertIn("NOPERM", denied)
            self.assertNotIn("subscribe", denied)

            with self.disposable_api(app=app) as base, self.disposable_worker(
                app=app, extra_env={
                    "OUTBOX_POLL_INTERVAL": "50ms", "OUTBOX_RETRY_BASE": "100ms",
                    "OUTBOX_RETRY_MAX": "400ms", "OUTBOX_BROKER_COOLDOWN_BASE": "100ms",
                    "OUTBOX_BROKER_COOLDOWN_MAX": "300ms",
                },
            ) as (_, _worker), self.disposable_edge(app=app) as (
                edge_name, ws_url, ops_base,
            ):
                with self.disposable_edge(
                    app=app, redis_user="worker", redis_pw=redis_password(), wait_ready=False,
                ) as (_, _, bad_ops_base):
                    wait_http(bad_ops_base, "/healthz", 200, timeout=20)
                    self.assertEqual(self.http_status_headers(bad_ops_base, "/healthz")[0], 200)
                    self.assertEqual(
                        self.http_json(bad_ops_base, "/readyz"), (503, {"error": "unready"}))

                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                sender = self.app_client(base, app, "human", "sender", "join send history")
                reader = self.app_client(base, app, "human", "reader", "join history")
                room = provisioner.provision("group", [
                    dict(kind="human", sub="sender"), dict(kind="human", sub="reader"),
                ])
                subscription = LiveSubscription.open(ws_url, reader.token(), room, timeout=10)
                try:
                    try:
                        subprocess.run(
                            COMPOSE + ["stop", "redis"], check=True,
                            capture_output=True, text=True, timeout=30,
                        )
                        self.assertIn(
                            self.close_or_drop(subscription.ws, timeout=15), (4503, None))
                        self.wait_metrics(
                            ops_base,
                            lambda values: values.get(
                                "messaging_ws_subscribe_errors_total", 0) >= 1,
                            timeout=15, description="broker outage subscription error",
                        )
                        self.assertEqual(
                            self.http_status_headers(ops_base, "/healthz")[0], 200)
                        self.wait_until(
                            "edge unready after broker stop",
                            lambda: self.http_json(ops_base, "/readyz")[0] == 503,
                            timeout=15,
                        )
                        self.assertEqual(
                            self.http_json(ops_base, "/readyz"), (503, {"error": "unready"}))
                        self.assertEqual(self.http_status_headers(base, "/readyz")[0], 200)
                        sent = sender.send(room, "outage-1", "committed while redis is down")
                        self.assertEqual(sent["seq"], 1)
                        self.assertEqual(reader.history(room), [sent])
                    finally:
                        active_exc = sys.exc_info()[1]
                        try:
                            subprocess.run(
                                COMPOSE + ["start", "redis"], check=True,
                                capture_output=True, text=True, timeout=30,
                            )
                            self.wait_redis_healthy()
                        except Exception:
                            if active_exc is None:
                                raise

                    wait_http(ops_base, "/readyz", 200, timeout=30)
                    self.wait_outbox(
                        app, room, lambda value: value["published"], timeout=40,
                        description="worker backlog publication after broker recovery",
                    )
                    syncer = RoomSyncer(reader, ws_url, room, cursor=0, timeout=10)
                    with syncer:
                        syncer.wait_for_seq(1, timeout=15)
                        self.assertEqual(syncer.messages, [sent])
                        live = sender.send(room, "outage-2", "live after recovery")
                        syncer.wait_for_seq(2, timeout=15)
                        self.assertEqual(syncer.messages, [sent, live])

                    drain_subscription = LiveSubscription.open(
                        ws_url, reader.token(), room, timeout=10)
                    try:
                        stop = subprocess.run(
                            ["docker", "stop", "-t", "15", edge_name],
                            capture_output=True, text=True, timeout=30,
                        )
                        self.assertEqual(stop.returncode, 0, stop.stderr)
                        self.assert_ws_close(
                            drain_subscription.ws, 1012, "service restart", timeout=15)
                    finally:
                        drain_subscription.close()
                    exit_code = subprocess.check_output(
                        ["docker", "inspect", "--format", "{{.State.ExitCode}}", edge_name],
                        text=True, timeout=10,
                    ).strip()
                    self.assertEqual(exit_code, "0")
                    logs = subprocess.check_output(
                        ["docker", "logs", edge_name], stderr=subprocess.STDOUT,
                        text=True, timeout=10,
                    )
                    self.assertIn("edge_drain", logs)
                    first_row = self.outbox_row(app, room, seq=1)
                    second_row = self.outbox_row(app, room, seq=2)
                    for label, forbidden in (
                        ("app", app), ("room", room), ("room_lower", room.lower()),
                        ("sent_id", sent["id"]), ("live_id", live["id"]),
                        ("first_outbox_id", first_row["id"]), ("second_outbox_id", second_row["id"]),
                        ("sent_text", sent["text"]), ("live_text", live["text"]),
                        ("sender_token", sender.token()), ("reader_token", reader.token()),
                        ("edge_redis_password", password), ("redis_password", redis_password()),
                        ("redis_test_password", redis_test_password()),
                        ("messaging_password", messaging_password()),
                    ):
                        self.assertFalse(forbidden in logs, f"edge drain logs leaked {label}")
                finally:
                    subscription.close()
        finally:
            self.cleanup_app(app)

    def test_edge_broker_and_client_keepalive(self):
        app = self.new_app()
        try:
            with self.disposable_api(app=app) as base, self.disposable_worker(
                app=app, extra_env={"OUTBOX_POLL_INTERVAL": "50ms"},
            ) as (_, _worker), self.disposable_edge(
                app=app,
                extra_env={
                    "WS_BROKER_PING_INTERVAL": "500ms",
                    "WS_BROKER_PONG_TIMEOUT": "2s",
                    "WS_PING_INTERVAL": "500ms",
                    "WS_PONG_TIMEOUT": "2s",
                },
            ) as (_, ws_url, ops_base):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                reader = self.app_client(base, app, "human", "reader", "join send history")
                room = provisioner.provision("group", [dict(kind="human", sub="reader")])

                # The RoomSyncer auto-pongs; it must survive both the Redis
                # subscribed-mode keepalive and the edge's client heartbeat.
                with RoomSyncer(reader, ws_url, room, cursor=0, timeout=10) as syncer:
                    stalled = LiveSubscription.open(
                        ws_url, reader.token(), room, auto_pong=False)
                    try:
                        sleep(3.0)
                        self.assertIsNone(syncer._terminal)
                        self.assertEqual(syncer._conn_gen, 1)
                        self.assertTrue(syncer._reader_thread.is_alive())
                        # A client that never pongs is closed by the edge. The
                        # exact transport error is a drop; a close frame is
                        # also acceptable.
                        with self.assertRaises(WebSocketError):
                            stalled.ws.recv_text(timeout=5)
                    finally:
                        stalled.close()
                    self.wait_metrics(
                        ops_base,
                        lambda values: (
                            values.get("messaging_ws_connections_active") == 1
                            and values.get("messaging_ws_subscribe_errors_total", 0) == 0
                        ),
                        timeout=10, description="keepalive survival metrics",
                    )
                    sent = reader.send(room, "keepalive-1", "after keepalive")
                    syncer.wait_for_seq(1, timeout=10)
                    self.assertEqual(syncer.messages, [sent])
                    self.assertEqual(syncer._conn_gen, 1)
                    self.assertIsNone(syncer._terminal)
        finally:
            self.cleanup_app(app)

    def wait_published(self, app, room, seq, event_type="message.created.v1"):
        """Wait until the worker has handed this event to Redis."""
        self.wait_until(f"{event_type} publication for seq {seq}", lambda: sql(f"""
            SELECT published_at IS NOT NULL FROM outbox WHERE app='{app}'
            AND conversation='{uuid.UUID(room)}' AND seq={seq} AND event_type='{event_type}';
        """) == "t", timeout=30)

    @contextmanager
    def recall_stack(self):
        """API, worker and edge for one new application, with a sender and a reader in a group."""
        app = self.new_app()
        try:
            with self.disposable_api(app=app) as base, self.disposable_worker(
                app=app, extra_env={"OUTBOX_POLL_INTERVAL": "50ms"},
            ), self.disposable_edge(app=app) as (_, ws_url, ops_base):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                sender = self.app_client(base, app, "human", "sender", "send")
                reader = self.app_client(base, app, "human", "reader", "history")
                room = provisioner.provision(
                    "group", [dict(kind="human", sub="sender"), dict(kind="human", sub="reader")])
                first = sender.send(room, "live-1", "recall-me-" + uuid.uuid4().hex, metadata={"k": "v"})
                second = sender.send(room, "live-2", "stays")
                for seq in (1, 2):
                    self.wait_published(app, room, seq)
                yield app, ws_url, ops_base, room, sender, reader, first, second
        finally:
            self.cleanup_app(app)

    def test_edge_live_recall_replaces_the_delivered_message(self):
        with self.recall_stack() as (app, ws_url, _, room, sender, reader, first, second):
            delivered, recalled = [], []
            syncer = RoomSyncer(reader, ws_url, room, on_message=delivered.append,
                                on_redaction=recalled.append, timeout=10)
            with syncer, LiveSubscription.open(ws_url, reader.token(), room) as raw:
                syncer.wait_for_seq(2, timeout=10)
                self.assertEqual(syncer.messages, [first, second])
                tombstone = sender.redact_message(room, 1)
                # The hint is metadata only and arrives for a seq below the cursor.
                hint = raw.recv_hint(timeout=15)
                self.assertEqual((hint["event_type"], hint["seq"], hint["conversation_id"]),
                                 ("message.redacted.v1", 1, room))
                syncer.wait_for_redaction(1, timeout=15, reconnect=False)
                self.assertEqual(syncer.messages, [tombstone, second])
                self.assertNotIn("text", syncer.messages[0])
                self.assertEqual((recalled, delivered), ([tombstone], [first, second]))
                self.assertEqual(syncer.cursor, 2)
                self.assertEqual(syncer._conn_gen, 1)  # from the live hint, not reconnect healing
                third = sender.send(room, "live-3", "after the recall")
                syncer.wait_for_seq(3, timeout=10, reconnect=False)
                self.assertEqual(syncer.messages, [tombstone, second, third])

    def test_edge_offline_recall_is_healed_on_reconnect(self):
        with self.recall_stack() as (app, ws_url, ops_base, room, sender, reader, first, second):
            delivered, recalled = [], []
            with RoomSyncer(reader, ws_url, room, on_message=delivered.append, on_redaction=recalled.append,
                            backoff_base=0.05, backoff_max=0.2, timeout=10) as syncer:
                syncer.wait_for_seq(2, timeout=10)
                # Drop the transport underneath the syncer, without closing the syncer.
                syncer._ws.ws._sock.shutdown(socket.SHUT_RDWR)
                self.wait_until("dropped stream noticed", lambda: syncer._terminal is not None)
                self.wait_metrics(
                    ops_base, lambda values: values.get("messaging_ws_connections_active") == 0,
                    description="edge released the dropped socket",
                )
                tombstone = sender.redact_message(room, 1)
                third = sender.send(room, "live-3", "sent while away")
                # Both hints are published with nobody subscribed, so neither is replayed.
                self.wait_published(app, room, 1, "message.redacted.v1")
                self.wait_published(app, room, 3)
                self.assertEqual(syncer.messages, [first, second])
                self.assertEqual(syncer.pending_redactions, set())

                syncer.wait_for_redaction(1, timeout=15, reconnect=True)
                self.assertEqual(syncer._conn_gen, 2)
                self.assertEqual(syncer.messages, [tombstone, second, third])
                self.assertEqual((recalled, delivered), ([tombstone], [first, second, third]))
                self.assertEqual(syncer.cursor, 3)

    def test_edge_group_deletion_closes_subscribers_without_retry(self):
        app = self.new_app()
        try:
            with self.disposable_api(app=app) as base, self.disposable_worker(
                app=app, extra_env={"OUTBOX_POLL_INTERVAL": "50ms"},
            ), self.disposable_edge(
                app=app, extra_env={"WS_REVALIDATION_INTERVAL": "500ms"},
            ) as (_, ws_url, ops_base):
                provisioner = self.app_client(base, app, "service", "adapter", "provision")
                manager = self.app_client(base, app, "human", "manager", "send history conversations:delete")
                reader = self.app_client(base, app, "human", "reader", "history")
                room = provisioner.provision("group", [
                    dict(kind="human", sub="manager", role="manager"), dict(kind="human", sub="reader"),
                ])
                sent = manager.send(room, "doomed-1", "before deletion")
                self.wait_published(app, room, 1)
                with RoomSyncer(reader, ws_url, room, backoff_base=0.05, backoff_max=0.2,
                                timeout=10) as syncer, LiveSubscription.open(ws_url, reader.token(), room) as raw:
                    syncer.wait_for_seq(1, timeout=10)
                    self.assertIsNone(manager.delete_group(room))
                    # Deletion publishes no hint: the revalidation sweep finds no membership.
                    self.assert_ws_close(raw.ws, 4403, "not authorized", timeout=10)
                    self.wait_until("syncer saw the close", lambda: syncer._terminal is not None)
                    started = monotonic()
                    with self.assertRaises(WebSocketClosed) as closed:
                        syncer.wait_for_seq(2, timeout=10, reconnect=True)
                    self.assertEqual(closed.exception.code, 4403)
                    self.assertLess(monotonic() - started, 5)  # terminal, not retried until timeout
                    self.assertEqual(syncer._conn_gen, 1)
                    self.assertEqual(syncer.messages, [sent])
                self.wait_metrics(
                    ops_base,
                    lambda values: (values.get("messaging_ws_revocation_closes_total", 0) == 2
                                    and values.get("messaging_ws_connections_active") == 0),
                    description="both subscribers revoked",
                )
                self.assert_auth_close(ws_url, reader.token(), room, 4403, "not authorized")
                self.denied(404, reader.history, room, code="unavailable")
        finally:
            self.cleanup_app(app)


class V5MessagingTests(PostgresMessagingTests):
    """Fixtures for inbox, read state, recall and deletion; principals are new in every test."""

    SCOPES = "join leave send history members:read conversations:delete invites:write"
    CREATED, REDACTED = "message.created.v1", "message.redacted.v1"

    def setUp(self):
        self.tag = uuid.uuid4().hex[:10]
        self.provisioner = self.signed_client("service", "adapter", "provision")
        self.management = self.signed_client(
            "service", "management", "members:write members:read conversations:delete send history",
        )

    def actor(self, name, kind="human", scopes=None):
        subject = f"{name}-{self.tag}"
        actor = self.signed_client(kind, subject, scopes or self.SCOPES)
        actor.ref = dict(kind=kind, sub=subject)
        actor.principal = f"{kind}:{subject}"
        return actor

    def group(self, *members, manager=None, **options):
        seeds = [dict(member.ref) for member in members]
        if manager is not None:
            seeds.insert(0, dict(manager.ref, role="manager"))
        return self.provisioner.provision("group", seeds, **options)

    def direct(self, first, second):
        return self.provisioner.provision("direct", [first.ref, second.ref])

    @staticmethod
    def room_counts(room):
        room = uuid.UUID(room)
        query = " UNION ALL ".join(
            f"SELECT '{table}', count(*) FROM {table} "
            f"WHERE {'id' if table == 'conversations' else 'conversation'}='{room}'"
            for table in ROOM_TABLES
        )
        return {table: int(count) for table, count in
                (line.split("|") for line in sql(query + ";").splitlines())}

    def assert_room_gone(self, room):
        self.assertEqual(self.room_counts(room), dict.fromkeys(ROOM_TABLES, 0))

    @staticmethod
    def member_state(room, actor):
        """(read_seq, joined_at, role) of a member, or None."""
        row = sql(f"""
            SELECT read_seq, {sql_timestamp('joined_at')}, role FROM members
            WHERE app='demo' AND conversation='{uuid.UUID(room)}' AND principal='{actor.principal}';
        """)
        if not row:
            return None
        read_seq, joined_at, role = row.split("|")
        return int(read_seq), joined_at, role

    @staticmethod
    def events(room):
        return [(int(seq), event) for seq, event in (line.split("|") for line in sql(f"""
            SELECT seq, event_type FROM outbox
            WHERE app='demo' AND conversation='{uuid.UUID(room)}' ORDER BY seq, event_type;
        """).splitlines())]

    @staticmethod
    def activity(room):
        return sql(f"""
            SELECT last_seq, {sql_timestamp('last_activity_at')} FROM conversations
            WHERE app='demo' AND id='{uuid.UUID(room)}';
        """)

    def inbox_entry(self, actor, room):
        entries = actor.list_conversations(limit=100)["conversations"]
        matches = [entry for entry in entries if entry["id"] == room]
        self.assertEqual(len(matches), 1, entries)
        return matches[0]

    def send_raw(self, actor, room, body):
        return self.http_response(actor, "POST", actor.path(room) + "/messages", body.encode())

    def redact(self, actor, room, seq):
        return self.response(actor, room, f"messages/{seq}/redact")


class EngineReadinessTest(V5MessagingTests):
    INVALID = (400, {"error": "invalid_request"})
    UNAVAILABLE = (404, {"error": "unavailable"})

    def test_reply_to_seq(self):
        manager, bob = self.actor("mgr"), self.actor("bob")
        room = self.group(bob, manager=manager)
        root = manager.send(room, "root", "root")
        self.assertEqual(set(root), {"id", "seq", "sender", "created_at", "text"})
        self.assertRegex(root["created_at"], TIMESTAMP_PATTERN)
        reply = bob.send(room, "reply", "re: root", reply_to_seq=1)
        self.assertEqual((reply["seq"], reply["reply_to_seq"]), (2, 1))
        self.assertEqual(bob.send(room, "reply", "re: root", reply_to_seq=1), reply)
        self.denied(409, bob.send, room, "reply", "re: root", code="key_conflict")
        self.denied(409, bob.send, room, "reply", "re: root", reply_to_seq=2, code="key_conflict")
        for target in (3, 9223372036854775807):
            self.denied(409, bob.send, room, "ahead", "x", reply_to_seq=target, code="reply_target_not_found")
        for raw in ("0", "-1", "1.5", '"1"', "null", "9223372036854775808"):
            with self.subTest(reply_to_seq=raw):
                self.assertEqual(self.send_raw(
                    bob, room, '{"client_key":"bad","text":"x","reply_to_seq":%s}' % raw), self.INVALID)

        # A tombstone is still a valid reply target.
        tombstone = manager.redact_message(room, 1)
        late = bob.send(room, "late", "re: recalled", reply_to_seq=1)
        self.assertEqual((late["seq"], late["reply_to_seq"]), (3, 1))
        self.assertEqual(manager.history(room), [tombstone, reply, late])

    def test_mentions(self):
        manager, bob, bot = self.actor("mgr"), self.actor("bob"), self.actor("bot", "agent")
        outsider = self.actor("out")
        room = self.group(bob, bot, manager=manager)
        refs = [bob.ref, manager.ref, bot.ref]  # self-mention included, deliberately unsorted
        sent = manager.send(room, "m1", "hello", mentions=refs)
        self.assertEqual(sent["mentions"], sorted([manager.principal, bob.principal, bot.principal]))
        self.assertEqual(manager.send(room, "m1", "hello", mentions=refs[::-1]), sent)  # order is not content
        self.denied(409, manager.send, room, "m1", "hello", mentions=refs[:2], code="key_conflict")
        self.denied(409, manager.send, room, "m1", "hello", code="key_conflict")

        self.denied(400, manager.send, room, "dup", "x", mentions=[bob.ref, bob.ref], code="invalid_request")
        for stranger in (outsider.ref, dict(kind="agent", sub=bob.ref["sub"])):
            self.denied(409, manager.send, room, "stranger", "x", mentions=[bob.ref, stranger],
                        code="mention_not_member")
        too_many = [dict(kind="human", sub=f"p{i}-{self.tag}") for i in range(33)]
        self.denied(400, manager.send, room, "many", "x", mentions=too_many, code="invalid_request")
        for raw in ("null", "{}", '["human:x"]', '[null]', '[{"kind":"human","sub":"x","role":"member"}]',
                    '[{"kind":"robot","sub":"x"}]'):
            with self.subTest(mentions=raw):
                self.assertEqual(self.send_raw(
                    manager, room, '{"client_key":"bad","text":"x","mentions":%s}' % raw), self.INVALID)

        bare = manager.send(room, "none", "no mentions", mentions=[])
        self.assertNotIn("mentions", bare)
        self.assertEqual(manager.send(room, "none", "no mentions"), bare)  # [] and absent are one send

        # A retry is matched before membership is checked again.
        bob.leave(room)
        self.assertEqual(manager.send(room, "m1", "hello", mentions=refs), sent)
        self.denied(409, manager.send, room, "m2", "x", mentions=[bob.ref], code="mention_not_member")
        self.assertEqual(manager.history(room), [sent, bare])

    def test_metadata(self):
        manager = self.actor("mgr")
        room = self.group(manager=manager)
        metadata = {"b": 1, "n": 9007199254740991,
                    "aa": [True, False, -9007199254740991, {"html": "<a&b>", "uni": "é 日本 😀"}]}
        sent = manager.send(room, "meta", "with metadata", metadata=metadata)
        self.assertEqual(sent["metadata"], metadata)
        self.assertEqual(list(sent["metadata"]), ["aa", "b", "n"])  # canonical bytewise key order
        reordered = (
            '{ "metadata" : { "n" : 9007199254740991 , "aa" : [ true , false , -9007199254740991 , '
            '{ "uni" : "é 日本 \\ud83d\\ude00" , "html" : "<a&b>" } ] , "b" : 1 } ,\n'
            '  "text" : "with metadata" , "client_key" : "meta" }'
        )
        self.assertEqual(self.send_raw(manager, room, reordered), (200, sent))
        self.denied(409, manager.send, room, "meta", "with metadata", metadata=dict(metadata, b=2),
                    code="key_conflict")
        self.denied(409, manager.send, room, "meta", "with metadata", code="key_conflict")
        empty = manager.send(room, "empty", "x", metadata={})
        self.assertEqual(empty["metadata"], {})
        self.denied(409, manager.send, room, "empty", "x", code="key_conflict")  # {} is not absent
        self.assertEqual(manager.history(room), [sent, empty])

        def nested(depth):
            value = 1
            for _ in range(depth):
                value = {"k": value}
            return value

        accepted = {
            "depth": nested(6),
            "bytes": {"k": "x" * 4088},  # exactly 4096 canonical bytes
            "keys": {f"k{i}": 1 for i in range(64)},
            "key-length": {"k" * 64: 1},
            "array": {"a": [0] * 64},
            "nodes": {"a": [0] * 64, "b": [0] * 61},
        }
        for i, (label, value) in enumerate(accepted.items()):
            with self.subTest(accepted=label):
                self.assertEqual(manager.send(room, f"ok-{i}", "x", metadata=value)["metadata"], value)
        last = self.activity(room)
        self.assertEqual(last.split("|")[0], str(2 + len(accepted)))

        rejected = [
            "null", "[]", '"text"', "1", "true",
            '{"a":1.5}', '{"a":1.0}', '{"a":1e3}', '{"a":9007199254740992}', '{"a":-9007199254740992}',
            '{"a":1,"a":2}', '{"a":{"b":1,"b":1}}',
            '{"a":"\\u0000"}', '{"\\u0000":1}', '{"a":"\\ud800"}', '{"a":"x\\udc00"}', '{"":1}',
            *(json.dumps(value, separators=(",", ":")) for value in (
                nested(7), {"k": "x" * 4089}, {f"k{i}": 1 for i in range(65)}, {"k" * 65: 1},
                {"a": [0] * 65}, {"a": [0] * 64, "b": [0] * 62},
            )),
        ]
        for raw in rejected:
            with self.subTest(rejected=raw[:60]):
                self.assertEqual(self.send_raw(
                    manager, room, '{"client_key":"bad","text":"x","metadata":%s}' % raw), self.INVALID)
        self.assertEqual(self.activity(room), last)

    def test_self_recall(self):
        manager, bob, carol, outsider = (self.actor(name) for name in ("mgr", "bob", "carol", "out"))
        room = self.group(bob, carol, manager=manager)
        first = bob.send(room, "r1", "first secret", mentions=[carol.ref], metadata={"k": "v"})
        second_options = dict(reply_to_seq=1, mentions=[manager.ref], metadata={"k": 1})
        second = bob.send(room, "r2", "second secret", **second_options)
        third = bob.send(room, "r3", "third")
        activity = self.activity(room)
        created_events = [(1, self.CREATED), (2, self.CREATED), (3, self.CREATED)]

        # Recall belongs to the sender alone: no moderation, no existence oracle.
        for label, actor, seq in (
            ("manager", manager, 2), ("member", carol, 2), ("service", self.management, 2),
            ("outsider", outsider, 2), ("missing seq", bob, 99),
        ):
            with self.subTest(label):
                self.assertEqual(self.redact(actor, room, seq), self.UNAVAILABLE)
        for token in ("0", "02", "-1", "+2", "two", "9223372036854775808"):
            with self.subTest(seq=token):
                self.assertEqual(self.redact(bob, room, token), self.INVALID)
        self.assertEqual(self.http_response(bob, "POST", bob.path(room) + "/messages/2/redact", b"{}"),
                         self.INVALID)
        self.assertEqual(self.events(room), created_events)

        status, tombstone = self.redact(bob, room, 2)
        self.assertEqual(status, 200)
        self.assertEqual(set(tombstone), {"id", "seq", "sender", "created_at", "redacted_at"})
        for field in ("id", "seq", "sender", "created_at"):
            self.assertEqual(tombstone[field], second[field])
        self.assertRegex(tombstone["redacted_at"], TIMESTAMP_PATTERN)
        self.assertGreaterEqual(tombstone["redacted_at"], tombstone["created_at"])
        self.assertEqual(carol.history(room), [first, tombstone, third])
        self.assertEqual(self.activity(room), activity)  # a recall is not activity
        self.assertEqual(sql(f"""
            SELECT body IS NULL AND reply_to_seq IS NULL AND cardinality(mentions) = 0 AND metadata IS NULL
            FROM messages WHERE app='demo' AND conversation='{room}' AND seq=2;
        """), "t")
        recalled_events = [(1, self.CREATED), (2, self.CREATED), (2, self.REDACTED), (3, self.CREATED)]
        self.assertEqual(self.events(room), recalled_events)

        # The stored digest still identifies the recalled send.
        self.assertEqual(bob.send(room, "r2", "second secret", **second_options), tombstone)
        self.denied(409, bob.send, room, "r2", "changed", **second_options, code="key_conflict")
        self.denied(409, bob.send, room, "r2", "second secret", code="key_conflict")

        # Past the window a repeat is still idempotent, a first recall is not.
        sql(f"""
            UPDATE messages SET created_at=created_at - interval '31 seconds'
            WHERE app='demo' AND conversation='{room}';
        """)
        status, again = self.redact(bob, room, 2)
        self.assertEqual((status, again), (200, dict(tombstone, created_at=again["created_at"])))
        self.assertLess(again["created_at"], tombstone["created_at"])
        self.assertEqual(self.redact(bob, room, 1), (409, {"error": "recall_window_expired"}))
        self.assertEqual(self.events(room), recalled_events)
        kept = carol.history(room, limit=1)[0]
        self.assertEqual(kept, dict(first, created_at=kept["created_at"]))

        # Late in the window a first recall still succeeds.
        sql(f"""
            UPDATE messages SET created_at=statement_timestamp() - interval '20 seconds'
            WHERE app='demo' AND conversation='{room}' AND seq=3;
        """)
        self.assertEqual(self.redact(bob, room, 3)[0], 200)

        # Removal revokes recall, including the idempotent replay of a tombstone.
        self.management.remove_member(room, **bob.ref)
        for seq in (1, 2):
            self.assertEqual(self.redact(bob, room, seq), self.UNAVAILABLE)

    def test_history_pagination(self):
        manager, outsider = self.actor("mgr"), self.actor("out")
        room = self.group(manager=manager)
        self.assertEqual(manager.history_page(room), {"messages": [], "last_seq": 0})
        sent = [manager.send(room, f"p{i}", f"message {i}") for i in range(1, 54)]

        def page(**options):
            result = manager.history_page(room, **options)
            self.assertEqual(set(result), {"messages", "last_seq"})
            self.assertEqual(result["last_seq"], 53)
            for message in result["messages"]:
                self.assertEqual(message, sent[message["seq"] - 1])
            return [message["seq"] for message in result["messages"]]

        # No cursor means the latest page, still ascending.
        self.assertEqual(page(), list(range(4, 54)))
        self.assertEqual(page(limit=3), [51, 52, 53])
        self.assertEqual(self.response(manager, room, "messages", method="GET"),
                         (200, {"messages": sent[-50:], "last_seq": 53}))
        # Backward scroll.
        self.assertEqual(page(before=51, limit=3), [48, 49, 50])
        self.assertEqual(page(before=4, limit=3), [1, 2, 3])
        self.assertEqual(page(before=2, limit=3), [1])
        self.assertEqual(page(before=1), [])
        self.assertEqual(page(before=1000, limit=2), [52, 53])
        # Forward catch-up.
        self.assertEqual(page(after=0, limit=3), [1, 2, 3])
        self.assertEqual(page(after=3, limit=3), [4, 5, 6])
        self.assertEqual(page(after=51), [52, 53])
        self.assertEqual(page(after=53), [])
        self.assertEqual(page(after=1000), [])
        for query in ("after=1&before=3", "before=0", "before=x", "after=-1", "limit=0", "limit=101",
                      "before=3&before=4", "cursor=1"):
            with self.subTest(query=query):
                self.assertEqual(self.response(manager, room, "messages?" + query, method="GET"), self.INVALID)
        self.denied(404, outsider.history_page, room, code="unavailable")

    def test_new_members_start_read_and_send_advances_sender(self):
        manager, bob, joiner, invitee, added = (
            self.actor(name) for name in ("mgr", "bob", "joiner", "invitee", "added"))
        room = self.group(bob, manager=manager, admission="open")
        for i in range(1, 4):
            manager.send(room, f"s{i}", f"seed {i}")
        self.assertEqual(self.member_state(room, manager)[0], 3)
        self.assertEqual(self.member_state(room, bob)[0], 0)

        joiner.join(room)
        invitation = manager.create_invitation(room, **invitee.ref)
        invitee.accept_invitation(invitation["id"])
        self.management.add_member(room, **added.ref)
        for actor in (joiner, invitee, added):
            with self.subTest(actor.principal):
                self.assertEqual(self.member_state(room, actor)[0], 3)
                entry = self.inbox_entry(actor, room)
                self.assertEqual((entry["read_seq"], entry["last_seq"], entry["unread_count"]), (3, 3, 0))
                self.assertEqual([message["seq"] for message in actor.history(room)], [1, 2, 3])

        bob.send(room, "s4", "from bob")
        self.assertEqual(self.member_state(room, bob)[0], 4)  # only the sender advances
        before = {actor: self.member_state(room, actor) for actor in (joiner, invitee, added)}
        self.assertEqual([state[0] for state in before.values()], [3, 3, 3])
        joiner.join(room)
        invitee.accept_invitation(invitation["id"])
        self.management.add_member(room, **added.ref)
        for actor, state in before.items():
            self.assertEqual(self.member_state(room, actor), state)  # repeats change nothing
        joiner.leave(room)
        joiner.join(room)
        self.assertEqual(self.member_state(room, joiner)[0], 4)

    def test_mark_read(self):
        manager, bob, outsider = self.actor("mgr"), self.actor("bob"), self.actor("out")
        room = self.group(bob, manager=manager)
        for i in range(1, 5):
            manager.send(room, f"s{i}", f"seed {i}")

        def state(read, last=4):
            return {"read_seq": read, "last_seq": last, "unread_count": last - read}

        self.assertEqual(bob.mark_read(room, 0), state(0))
        self.assertEqual(bob.mark_read(room, 2), state(2))
        for seq in (2, 1, 0):
            self.assertEqual(bob.mark_read(room, seq), state(2))  # never backwards
        for seq in (5, 9223372036854775807):
            self.denied(400, bob.mark_read, room, seq, code="invalid_request")
        for raw in ('{"seq":-1}', '{"seq":1.0}', '{"seq":null}', '{"seq":"3"}', "{}", '{"seq":3,"x":1}',
                    '{"seq":3,"seq":3}', "", "[3]"):
            with self.subTest(body=raw):
                self.assertEqual(self.http_response(bob, "POST", bob.path(room) + "/read", raw.encode()),
                                 self.INVALID)
        self.assertEqual(self.member_state(room, bob)[0], 2)
        # A non-member learns nothing, not even whether the sequence exists.
        for seq in (0, 1, 999999):
            self.denied(404, outsider.mark_read, room, seq, code="unavailable")
        self.denied(404, self.management.mark_read, room, 1, code="unavailable")
        self.denied(404, bob.mark_read, str(uuid.uuid4()), 0, code="unavailable")
        self.denied(403, self.actor("bob", scopes="send").mark_read, room, 1, code="scope_denied")

        # MarkRead takes no conversation lock: it completes while one is held,
        # although a send demonstrably queues behind that same lock.
        lock = f"PERFORM id FROM conversations WHERE app='demo' AND id='{uuid.UUID(room)}' FOR UPDATE"
        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.transaction_gate(lock) as controller:
                queued = pool.submit(self.response, manager, room, "messages",
                                     dict(client_key="queued", text="queued"))
                self.waiting_backend(controller, queued, CONVERSATION_LOCK_WAIT,
                                     "send did not queue on the conversation lock")
                self.assertEqual(bob.mark_read(room, 4), state(4))
                self.assertFalse(queued.done())
            self.assertEqual(queued.result(timeout=5)[0], 200)

    def test_inbox(self):
        reader, peer = self.actor("reader"), self.actor("peer")
        empty = self.group(peer, manager=reader)
        plain = self.group(reader, manager=peer)
        direct = self.direct(reader, peer)
        recalled = self.group(reader, manager=peer)
        self.group(peer)  # not the reader's
        hello = peer.send(plain, "i1", "hello")
        peer.send(recalled, "i2", "kept")
        peer.send(recalled, "i3", "to be recalled")
        private = peer.send(direct, "i4", "direct hello")
        tombstone = peer.redact_message(recalled, 2)  # after the newer direct message

        page = reader.list_conversations()
        self.assertEqual(set(page), {"conversations"})
        entries = page["conversations"]
        self.assertEqual([entry["id"] for entry in entries], [direct, recalled, plain, empty])
        for entry, (kind, role, last_seq, last) in zip(entries, (
            ("direct", "member", 1, private),
            ("group", "member", 2, tombstone),  # tombstones count as unread
            ("group", "member", 1, hello),
            ("group", "manager", 0, None),
        )):
            with self.subTest(kind=kind, last_seq=last_seq):
                keys = {"id", "kind", "visibility", "admission", "created_at", "last_activity_at",
                        "role", "last_seq", "read_seq", "unread_count"}
                keys |= {"peer"} if kind == "direct" else set()
                keys |= {"last_message"} if last else set()
                self.assertEqual(set(entry), keys)
                self.assertEqual(
                    [entry[name] for name in ("kind", "role", "visibility", "admission",
                                              "last_seq", "read_seq", "unread_count")],
                    [kind, role, "private", "managed", last_seq, 0, last_seq],
                )
                self.assertEqual(entry.get("last_message"), last)
                self.assertEqual(entry["last_activity_at"], last["created_at"] if last else entry["created_at"])
        self.assertEqual(entries[0]["peer"], peer.principal)
        theirs, = peer.list_conversations(kind="direct")["conversations"]
        self.assertEqual(theirs["peer"], reader.principal)

        def walk(**options):
            ids, cursor = [], None
            while True:
                page = reader.list_conversations(limit=1, cursor=cursor, **options)
                self.assertEqual(len(page["conversations"]), 1)
                ids.append(page["conversations"][0]["id"])
                cursor = page.get("next_cursor")
                if cursor is None:
                    return ids
                self.assertRegex(cursor, r"^[A-Za-z0-9_-]{1,256}$")
                self.assertLess(len(ids), 10)

        self.assertEqual(walk(), [direct, recalled, plain, empty])
        self.assertEqual(walk(kind="group"), [recalled, plain, empty])
        self.assertEqual(walk(kind="direct"), [direct])
        # A cursor is bound to the filter that issued it.
        cursors = {kind: reader.list_conversations(limit=1, kind=kind)["next_cursor"]
                   for kind in (None, "group")}
        for issued, used in ((None, "group"), (None, "direct"), ("group", None), ("group", "direct")):
            with self.subTest(issued=issued, used=used):
                self.denied(400, reader.list_conversations, limit=1, cursor=cursors[issued], kind=used,
                            code="invalid_request")
        for query in ("limit=0", "limit=101", "kind=room", "kind=", "cursor=bad!", "cursor=",
                      "limit=1&limit=2", "unknown=1"):
            with self.subTest(query=query):
                self.assertEqual(self.http_response(reader, "GET", "/v1/conversations?" + query), self.INVALID)
        self.denied(403, self.actor("reader", scopes="send").list_conversations, code="scope_denied")

        # Equal activity falls back to the ID, and a microsecond outranks the ID.
        rooms = [direct, recalled, plain, empty]
        stamp = "2026-02-03 04:05:06.123456+00"
        sql(f"""
            UPDATE conversations SET created_at='2026-01-01 00:00:00+00', last_activity_at='{stamp}'
            WHERE app='demo' AND id IN ({",".join(f"'{room}'" for room in rooms)});
        """)
        self.assertEqual(walk(), sorted(rooms, reverse=True))
        sql(f"""
            UPDATE conversations SET last_activity_at='2026-02-03 04:05:06.123457+00'
            WHERE app='demo' AND id='{min(rooms)}';
        """)
        self.assertEqual(walk(), [min(rooms), *sorted(set(rooms) - {min(rooms)}, reverse=True)])

    def test_member_listing(self):
        manager, bob, outsider = self.actor("mgr"), self.actor("bob"), self.actor("out")
        bot = self.actor("bot", "agent")
        room = self.group(bob, bot, manager=manager)
        direct = self.direct(manager, bob)
        expected = sorted([(bot.principal, "member"), (manager.principal, "manager"), (bob.principal, "member")])

        def listing(actor, target, limit=50):
            rows, cursor = [], None
            while True:
                page = actor.list_members(target, limit=limit, cursor=cursor)
                self.assertLessEqual(set(page), {"members", "next_cursor"})
                self.assertLessEqual(len(page["members"]), limit)
                for member in page["members"]:
                    self.assertEqual(set(member), {"principal", "role", "joined_at"})  # never read_seq
                    self.assertRegex(member["joined_at"], TIMESTAMP_PATTERN)
                    rows.append((member["principal"], member["role"]))
                cursor = page.get("next_cursor")
                if cursor is None:
                    return rows
                self.assertLess(len(rows), 10)

        for actor in (manager, bob, bot, self.management):
            for limit in (1, 2, 3, 50):
                with self.subTest(actor=getattr(actor, "principal", "service"), limit=limit):
                    self.assertEqual(listing(actor, room, limit), expected)
        for actor in (manager, self.management):
            self.assertEqual(listing(actor, direct, 1),
                             sorted([(manager.principal, "member"), (bob.principal, "member")]))
        self.denied(404, outsider.list_members, room, code="unavailable")
        self.denied(404, bot.list_members, direct, code="unavailable")
        missing = str(uuid.uuid4())
        for actor in (manager, self.management):
            self.denied(404, actor.list_members, missing, code="unavailable")
        with self.foreign_room(manager) as foreign:
            for actor in (manager, self.management):
                self.denied(404, actor.list_members, foreign, code="unavailable")
        self.denied(403, self.actor("bob", scopes="history").list_members, room, code="scope_denied")
        self.denied(403, self.provisioner.list_members, room, code="scope_denied")
        for query in ("limit=0", "limit=101", "cursor=bad!", "limit=1&limit=1", "unknown=1"):
            with self.subTest(query=query):
                self.assertEqual(self.response(manager, room, "members?" + query, method="GET"), self.INVALID)

        # An emptied group still exists for the service and is hidden from its former members.
        lonely = self.group(bob)
        self.management.remove_member(lonely, **bob.ref)
        self.assertEqual(self.management.list_members(lonely), {"members": []})
        self.denied(404, bob.list_members, lonely, code="unavailable")

    @contextmanager
    def foreign_room(self, manager):
        """A group in another application, with the same principal as its manager."""
        app, room = f"other-{self.tag}", str(uuid.uuid4())
        sql(f"""
            INSERT INTO conversations(app,id,kind,visibility,admission)
                VALUES ('{app}','{room}','group','public','open');
            INSERT INTO members(app,conversation,principal,role)
                VALUES ('{app}','{room}','{manager.principal}','manager');
        """)
        try:
            yield room
            self.assertEqual(sql(f"SELECT count(*) FROM members WHERE app='{app}';"), "1")
        finally:
            sql(f"""
                DELETE FROM outbox WHERE app='{app}';
                DELETE FROM messages WHERE app='{app}';
                DELETE FROM invitations WHERE app='{app}';
                DELETE FROM members WHERE app='{app}';
                DELETE FROM conversations WHERE app='{app}';
                DELETE FROM retired_provision_keys WHERE app='{app}';
            """)

    def test_members_add(self):
        manager, bob, new, boss = (self.actor(name) for name in ("mgr", "bob", "new", "boss"))
        room = self.group(bob, manager=manager)
        direct = self.direct(manager, bob)
        manager.send(room, "a1", "one")
        manager.send(room, "a2", "two")
        self.assertEqual(self.response(self.management, room, "members/add", new.ref), (204, None))
        state = self.member_state(room, new)
        self.assertEqual((state[0], state[2]), (2, "member"))
        manager.send(room, "a3", "three")
        for role in (None, "member"):
            self.management.add_member(room, **new.ref, role=role)
            self.assertEqual(self.member_state(room, new), state)  # keeps read_seq and joined_at
        self.denied(409, self.management.add_member, room, **new.ref, role="manager", code="already_member")
        self.denied(409, self.management.add_member, room, **manager.ref, role="member", code="already_member")
        self.management.add_member(room, **manager.ref)
        self.assertEqual(self.member_state(room, manager)[2], "manager")
        self.assertEqual(self.member_state(room, new), state)
        self.management.add_member(room, **boss.ref, role="manager")
        self.assertEqual(self.member_state(room, boss)[::2], (3, "manager"))

        for target in (direct, str(uuid.uuid4())):
            self.denied(404, self.management.add_member, target, **new.ref, code="unavailable")
        with self.foreign_room(manager) as foreign:
            self.denied(404, self.management.add_member, foreign, **new.ref, code="unavailable")
        for actor in (manager, self.actor("admin", scopes="members:write"), self.provisioner):
            self.denied(403, actor.add_member, room, **bob.ref, code="scope_denied")
        for data in (dict(new.ref, role="owner"), dict(kind="human"), dict(new.ref, extra=1)):
            with self.subTest(data=data):
                self.assertEqual(self.response(self.management, room, "members/add", data), self.INVALID)
        # The managing service administers without ever becoming a member.
        self.assertEqual(sql(f"""
            SELECT count(*) FILTER (WHERE principal LIKE 'service:%'), count(*)
            FROM members WHERE app='demo' AND conversation='{room}';
        """), "0|4")

    def test_members_add_closes_pending_invitations(self):
        manager, pending, stale = self.actor("mgr"), self.actor("pending"), self.actor("stale")
        room = self.group(manager=manager)
        live = manager.create_invitation(room, **pending.ref)
        overdue = manager.create_invitation(room, **stale.ref)
        sql(f"""
            UPDATE invitations SET created_at=statement_timestamp() - interval '2 hours',
                expires_at=statement_timestamp() - interval '1 hour'
            WHERE app='demo' AND id='{overdue['id']}';
        """)
        for actor, invitation, status in ((pending, live, "superseded"), (stale, overdue, "expired")):
            with self.subTest(status=status):
                self.management.add_member(room, **actor.ref)
                self.assertEqual(sql(f"""
                    SELECT status, resolved_at IS NOT NULL FROM invitations
                    WHERE app='demo' AND id='{invitation['id']}';
                """), f"{status}|t")
                # A later removal must not revive the invitation that admission consumed.
                self.management.remove_member(room, **actor.ref)
                self.denied(404, actor.accept_invitation, invitation["id"], code="unavailable")
                self.assertIsNone(self.member_state(room, actor))

    def test_group_deletion(self):
        manager, member, outsider, invitee = (
            self.actor(name) for name in ("mgr", "member", "out", "invitee"))
        key, service_key = f"del-{self.tag}", f"svc-{self.tag}"
        keyed = self.group(member, manager=manager, client_key=key)
        service_room = self.group(member, manager=manager, client_key=service_key)
        keyless = self.group(member, manager=manager)
        direct = self.direct(manager, member)
        # Everything deletion must remove, including a reply chain and a tombstone.
        for room in (keyed, service_room, keyless):
            member.send(room, "d1", "one")
            manager.send(room, "d2", "two", reply_to_seq=1)
            member.redact_message(room, 1)
            manager.create_invitation(room, **invitee.ref)
        full = dict(conversations=1, members=2, invitations=1, messages=2, outbox=3)

        for label, actor, room in (
            ("member", member, keyed), ("outsider", outsider, keyed), ("direct by member", manager, direct),
            ("direct by service", self.management, direct), ("missing", manager, str(uuid.uuid4())),
            ("missing for service", self.management, str(uuid.uuid4())),
        ):
            with self.subTest(label):
                self.assertEqual(self.response(actor, room, "delete"), self.UNAVAILABLE)
        with self.foreign_room(manager) as foreign:
            for actor in (manager, self.management):
                self.assertEqual(self.response(actor, foreign, "delete"), self.UNAVAILABLE)
        self.assertEqual(self.response(manager, keyed, "archive"), self.UNAVAILABLE)  # no such route
        for actor in (self.actor("mgr", scopes="join leave send history"), self.provisioner):
            self.assertEqual(self.response(actor, keyed, "delete"), (403, {"error": "scope_denied"}))
        for body in (b"{}", b" ", b"null"):
            with self.subTest(body=body):
                self.assertEqual(self.http_response(manager, "POST", manager.path(keyed) + "/delete", body),
                                 self.INVALID)
        for room in (keyed, service_room, keyless):
            self.assertEqual(self.room_counts(room), full)

        def retired_count():
            return int(sql("SELECT count(*) FROM retired_provision_keys WHERE app='demo';"))

        retired = retired_count()
        self.assertEqual(self.response(manager, keyed, "delete"), (204, None))
        self.assertIsNone(self.management.delete_group(service_room))
        self.assertEqual(retired_count(), retired + 2)
        self.assertIsNone(manager.delete_group(keyless))
        self.assertEqual(retired_count(), retired + 2)  # a keyless group leaves no row
        for room in (keyed, service_room, keyless):
            self.assert_room_gone(room)
            room_wire = uuid.UUID(room)
            self.assertEqual(sql(f"""
                SELECT event_type, conversation_kind, seq FROM durable_events
                WHERE app='demo' AND conversation='{room_wire}'
                  AND event_type='conversation.deleted.v1';
            """), "conversation.deleted.v1|group|2")
            self.assertEqual(sql(f"""
                SELECT string_agg(t.principal, ',' ORDER BY t.principal)
                FROM durable_event_targets t
                JOIN durable_events e ON e.insert_order = t.insert_order
                WHERE e.app='demo' AND e.conversation='{room_wire}'
                  AND e.event_type='conversation.deleted.v1';
            """), ",".join(sorted([manager.principal, member.principal])))
            for actor in (manager, self.management):
                self.assertEqual(self.response(actor, room, "delete"), self.UNAVAILABLE)
            self.denied(404, member.history, room, code="unavailable")
            self.denied(404, member.send, room, "d1", "one", code="unavailable")
        self.assertEqual(self.room_counts(direct)["conversations"], 1)
        self.assertEqual([entry["id"] for entry in member.list_conversations()["conversations"]], [direct])
        self.assertEqual(sql(f"""
            SELECT client_key, provision_creator, provision_hash ~ '^[0-9a-f]{{64}}$'
            FROM retired_provision_keys
            WHERE app='demo' AND client_key IN ('{key}','{service_key}') ORDER BY client_key;
        """).splitlines(), [f"{key}|service:adapter|t", f"{service_key}|service:adapter|t"])

        # A late retry of the original provisioning cannot resurrect the group.
        seeds = [dict(manager.ref, role="manager"), member.ref]
        for members in (seeds, seeds[::-1]):
            self.denied(404, self.provisioner.provision, "group", members, client_key=key, code="unavailable")
        self.denied(409, self.provisioner.provision, "group", seeds, "public", client_key=key,
                    code="key_conflict")
        self.denied(409, self.provisioner.provision, "group", seeds[:1], client_key=key, code="key_conflict")
        self.assertEqual(sql(f"SELECT count(*) FROM conversations WHERE app='demo' AND client_key='{key}';"), "0")


class EngineReadinessRacesTest(V5MessagingTests):
    """Both orders of each v5 write race, forced by locks rather than timing."""

    UNAVAILABLE = (404, {"error": "unavailable"})

    @staticmethod
    def row_of(room, column="conversation", row="NEW"):
        return f"{row}.app='demo' AND {row}.{column}='{uuid.UUID(room)}'"

    def seeded_room(self, **options):
        manager, writer = self.actor("mgr"), self.actor("writer")
        room = self.group(writer, manager=manager, **options)
        writer.send(room, "seed", "seed")
        return room, manager, writer

    def test_delete_first_blocks_queued_send(self):
        room, manager, writer = self.seeded_room()
        with self.write_gate("conversations", "DELETE", self.row_of(room, "id", "OLD")):
            deleted, sent = self.ordered_requests(
                self.advisory_gate(),
                lambda: self.response(manager, room, "delete"),
                lambda: self.response(writer, room, "messages", dict(client_key="race", text="too late")),
            )
        self.assertEqual((deleted, sent), ((204, None), self.UNAVAILABLE))
        self.assert_room_gone(room)

    def test_send_first_is_deleted_with_the_group(self):
        room, manager, writer = self.seeded_room()
        with self.write_gate("messages", "INSERT", self.row_of(room)):
            (status, sent), deleted = self.ordered_requests(
                self.advisory_gate(),
                lambda: self.response(writer, room, "messages", dict(client_key="race", text="just in time")),
                lambda: self.response(manager, room, "delete"),
            )
        self.assertEqual((status, sent["seq"], deleted), (200, 2, (204, None)))
        self.assert_room_gone(room)

    def test_delete_first_blocks_queued_recall_and_admission(self):
        newcomer = self.actor("newcomer")
        for operation in ("redact", "add"):
            with self.subTest(operation=operation):
                room, manager, writer = self.seeded_room()

                def queued():
                    if operation == "redact":
                        return self.redact(writer, room, 1)
                    return self.response(self.management, room, "members/add", newcomer.ref)

                with self.write_gate("conversations", "DELETE", self.row_of(room, "id", "OLD")):
                    deleted, second = self.ordered_requests(
                        self.advisory_gate(), lambda: self.response(manager, room, "delete"), queued)
                self.assertEqual((deleted, second), ((204, None), self.UNAVAILABLE))
                self.assert_room_gone(room)

    def keyed_room(self):
        key = f"race-{uuid.uuid4().hex[:12]}"
        room, manager, writer = self.seeded_room(client_key=key)
        seeds = [dict(manager.ref, role="manager"), writer.ref]

        def create(visibility):
            body = json.dumps(dict(kind="group", members=seeds, visibility=visibility,
                                   admission="managed", client_key=key)).encode()
            return self.http_response(self.provisioner, "POST", "/v1/conversations", body)

        return room, manager, key, create

    def assert_key_retired(self, room, key):
        self.assert_room_gone(room)
        self.assertEqual(sql(f"""
            SELECT (SELECT count(*) FROM conversations WHERE app='demo' AND client_key='{key}'),
                   (SELECT count(*) FROM retired_provision_keys WHERE app='demo' AND client_key='{key}');
        """), "0|1")
        self.assertEqual(sql("""
            SELECT count(*) FROM conversations c JOIN retired_provision_keys r
            ON r.app=c.app AND r.provision_creator=c.provision_creator AND r.client_key=c.client_key;
        """), "0")

    REPLAYS = (
        ("private", (404, {"error": "unavailable"})),  # identical content
        ("public", (409, {"error": "key_conflict"})),
    )

    def test_keyed_create_queued_behind_delete_cannot_resurrect(self):
        for visibility, expected in self.REPLAYS:
            with self.subTest(visibility=visibility):
                room, manager, key, create = self.keyed_room()
                # Pause after the row is deleted but before the commit: the create
                # passes its first retired-key check, then waits on the unique index.
                with self.write_gate("retired_provision_keys", "INSERT", f"NEW.client_key='{key}'"):
                    deleted, created = self.ordered_requests(
                        self.advisory_gate(),
                        lambda: self.response(manager, room, "delete"),
                        lambda: create(visibility),
                        second_wait="wait_event='transactionid' "
                                    "AND query LIKE 'INSERT INTO conversations(%ON CONFLICT%'",
                    )
                self.assertEqual((deleted, created), ((204, None), expected))
                self.assert_key_retired(room, key)

    @contextmanager
    def statement_gate(self, table):
        """Pause after an INSERT statement, even one that inserted nothing."""
        sql(f"""
            BEGIN;
            CREATE FUNCTION test_gate_write() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock({ADVISORY_GATE});
                RETURN NULL;
            END $$;
            CREATE TRIGGER test_gate_write AFTER INSERT ON {table}
            FOR EACH STATEMENT EXECUTE FUNCTION test_gate_write();
            COMMIT;
        """)
        try:
            yield
        finally:
            sql(f"DROP TRIGGER IF EXISTS test_gate_write ON {table}; DROP FUNCTION IF EXISTS test_gate_write();")

    def test_keyed_create_that_lost_the_insert_cannot_resurrect(self):
        for visibility, expected in self.REPLAYS:
            with self.subTest(visibility=visibility):
                room, manager, key, create = self.keyed_room()
                # The create has already hit the live row's key; delete commits
                # before it can read that row back.
                with self.statement_gate("conversations"), ThreadPoolExecutor(max_workers=1) as pool:
                    with self.advisory_gate() as controller:
                        created = pool.submit(create, visibility)
                        self.wait_at_gate(controller, created)
                        self.assertEqual(self.response(manager, room, "delete"), (204, None))
                        self.assertFalse(created.done())
                    self.assertEqual(created.result(timeout=5), expected)
                self.assert_key_retired(room, key)

    def test_keyed_create_before_delete_commits_returns_the_old_group(self):
        room, manager, key, create = self.keyed_room()
        with self.write_gate("conversations", "DELETE", self.row_of(room, "id", "OLD")):
            with ThreadPoolExecutor(max_workers=1) as pool:
                with self.advisory_gate() as controller:
                    deleted = pool.submit(self.response, manager, room, "delete")
                    self.wait_at_gate(controller, deleted)
                    # Still live to other transactions: the replay precedes the delete.
                    self.assertEqual(create("private"), (200, {"id": room}))
                    self.assertFalse(deleted.done())
                self.assertEqual(deleted.result(timeout=5), (204, None))
        self.assert_key_retired(room, key)

    def unread_room(self):
        reader, peer = self.actor("reader"), self.actor("peer")
        room = self.group(reader, peer)
        for i in range(1, 4):
            peer.send(room, f"u{i}", f"unread {i}")
        self.assertEqual(self.member_state(room, reader)[0], 0)
        return room, reader

    def test_mark_read_waiting_on_own_send_never_regresses(self):
        room, reader = self.unread_room()
        # The send has advanced read_seq to 4 but not committed. MarkRead's snapshot
        # still says last_seq=3 and it re-reads only its member row after the wait.
        with self.write_gate("outbox", "INSERT", self.row_of(room)):
            (status, sent), marked = self.ordered_requests(
                self.advisory_gate(),
                lambda: self.response(reader, room, "messages", dict(client_key="own", text="own send")),
                lambda: self.response(reader, room, "read", {"seq": 1}),
                second_wait="wait_event IN ('transactionid','tuple') "
                            "AND query LIKE 'UPDATE members m SET read_seq%'",
            )
        self.assertEqual((status, sent["seq"]), (200, 4))
        self.assertEqual(marked, (200, {"read_seq": 4, "last_seq": 4, "unread_count": 0}))
        self.assertEqual(self.member_state(room, reader)[0], 4)

    def test_own_send_waiting_on_mark_read_still_advances(self):
        room, reader = self.unread_room()
        condition = self.row_of(room) + f" AND NEW.principal='{reader.principal}'"
        with self.write_gate("members", "UPDATE", condition):
            marked, (status, sent) = self.ordered_requests(
                self.advisory_gate(),
                lambda: self.response(reader, room, "read", {"seq": 1}),
                lambda: self.response(reader, room, "messages", dict(client_key="own", text="own send")),
                second_wait="wait_event IN ('transactionid','tuple') "
                            "AND query LIKE 'UPDATE members SET read_seq%'",
            )
        self.assertEqual(marked, (200, {"read_seq": 1, "last_seq": 3, "unread_count": 2}))
        self.assertEqual((status, sent["seq"]), (200, 4))
        self.assertEqual(self.member_state(room, reader)[0], 4)


class DurableConsumersIntegrationTest(PostgresMessagingTests):
    SUBSCRIPTION_ROUTES = (
        ("POST", "/v1/subscriptions", b"{bad-json"),
        ("GET", "/v1/subscriptions", None),
        ("GET", "/v1/subscriptions/not-a-uuid", None),
        ("POST", "/v1/subscriptions/not-a-uuid/delete", b"{bad-json"),
        ("POST", "/v1/subscriptions/not-a-uuid/lease", b"{bad-json"),
        ("POST", "/v1/subscriptions/not-a-uuid/ack", b"{bad-json"),
        ("POST", "/v1/subscriptions/not-a-uuid/nack", b"{bad-json"),
        ("POST", "/v1/subscriptions/not-a-uuid/extend", b"{bad-json"),
        ("GET", "/v1/subscriptions/not-a-uuid/quarantine", None),
        ("POST", "/v1/subscriptions/not-a-uuid/quarantine/not-a-uuid/requeue", b"{bad-json"),
        ("POST", "/v1/subscriptions/not-a-uuid/reset", b"{bad-json"),
    )
    DURABLE_ROUTES = frozenset({
        "create_subscription", "list_subscriptions", "get_subscription",
        "delete_subscription", "lease_deliveries", "ack_deliveries",
        "nack_delivery", "extend_delivery", "list_quarantine",
        "requeue_delivery", "reset_subscription",
    })
    API_ROUTES = frozenset({
        "provision", "join", "leave", "remove_member", "set_member_role", "send",
        "history", "discover", "create_invitation", "list_room_invitations",
        "revoke_invitation", "list_invitations", "accept_invitation", "decline_invitation",
        "list_conversations", "delete_group", "list_members", "add_member", "mark_read",
        "redact_message", "create_subscription", "list_subscriptions", "get_subscription",
        "delete_subscription", "lease_deliveries", "ack_deliveries", "nack_delivery",
        "extend_delivery", "list_quarantine", "requeue_delivery", "reset_subscription",
        "not_found", "method_not_allowed", "cors_preflight", "cors_rejected",
    })
    CONSUMER_COUNTERS = (
        "messaging_consumer_leases_total",
        "messaging_consumer_acks_total",
        "messaging_consumer_nacks_total",
        "messaging_consumer_extends_total",
        "messaging_consumer_reclaimed_retry_total",
        "messaging_consumer_reclaimed_quarantined_total",
        "messaging_consumer_revoked_total",
        "messaging_consumer_deleted_total",
        "messaging_consumer_requeued_total",
        "messaging_consumer_resets_total",
        "messaging_consumer_cursor_expired_total",
    )
    CONSUMER_GAUGES = (
        "messaging_consumer_subscriptions",
        "messaging_consumer_unsequenced_events",
        "messaging_consumer_lag_events",
        "messaging_consumer_oldest_pending_age_seconds",
        "messaging_consumer_active_leases",
        "messaging_consumer_quarantined_events",
        "messaging_consumer_expired_subscriptions",
    )
    RETENTION_METRICS = (
        "messaging_retention_events_deleted_total",
        "messaging_retention_deliveries_deleted_total",
        "messaging_retention_sweep_errors_total",
    )

    @staticmethod
    def new_app():
        return f"durable-{uuid.uuid4().hex[:8]}"

    def raw(self, actor, method, path, payload=None):
        if payload is None:
            body = None
        elif isinstance(payload, bytes):
            body = payload
        else:
            body = json.dumps(payload).encode()
        return self.http_response(actor, method, path, body)

    def ack_batch(self, actor, token, sub_id, deliveries):
        result = actor.ack_deliveries(token, sub_id, [
            {"event_id": delivery["event_id"], "lease_token": delivery["lease_token"]}
            for delivery in deliveries
        ])
        self.assertEqual(
            [(item["event_id"], item["status"]) for item in result["results"]],
            [(delivery["event_id"], "acked") for delivery in deliveries],
        )
        return result

    def run_sweep(self, app, event_ttl="168h", delivery_ttl="168h"):
        env = {
            **os.environ,
            "DATABASE_URL": scratch_database_url("messaging"),
            "APP_ID": app,
            "EVENT_RETENTION_TTL": event_ttl,
            "DELIVERY_RETENTION_TTL": delivery_ttl,
        }
        command = COMPOSE + [
            "run", "--rm", "--no-deps", "-T",
            "-e", "DATABASE_URL", "-e", "APP_ID",
            "-e", "EVENT_RETENTION_TTL", "-e", "DELIVERY_RETENTION_TTL",
            "api", "sweep",
        ]
        res = subprocess.run(command, env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(res.returncode, 0, res.stderr)
        lines = [line for line in res.stdout.splitlines() if line.strip()]
        self.assertTrue(lines, f"sweep produced no JSON output: {res.stderr}")
        return json.loads(lines[-1])

    def metrics_with_body(self, base):
        with urlopen(base + "/metrics", timeout=5) as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(response.headers.get("Cache-Control"), "no-store")
            body = response.read().decode("utf-8")
        metrics = {}
        for line in body.splitlines():
            if not line or line.startswith("#"):
                continue
            name, _, value = line.partition(" ")
            try:
                metrics[name] = float(value.split()[0])
            except (IndexError, ValueError):
                continue
        return metrics, body

    def assert_tombstone_delivery(self, delivery, tombstone, secret_text):
        message = delivery["message"]
        self.assertEqual(set(message), {"id", "seq", "sender", "created_at", "redacted_at"})
        self.assertEqual(message["id"], tombstone["id"])
        self.assertEqual((message["seq"], message["sender"]), (2, "human:a"))
        self.assertGreaterEqual(message["redacted_at"], message["created_at"])
        for field in ("text", "reply_to_seq", "mentions", "metadata"):
            self.assertNotIn(field, message)
        raw = json.dumps(delivery)
        for hidden in (secret_text, "secret-meta", "human:b", '"text"', '"reply_to_seq"',
                       '"mentions"', '"metadata"'):
            self.assertNotIn(hidden, raw)

    def test_agent_only_scope_and_service_delegation_denial(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base:
            service = self.app_client(
                base, app, "service", "adapter",
                "events:consume provision members:write send history",
            )
            human = self.app_client(base, app, "human", "a", "events:consume send history")
            agent_plain = self.app_client(base, app, "agent", "plain", "send history")
            agent_a = self.app_client(base, app, "agent", "a", "events:consume send history")
            agent_b = self.app_client(base, app, "agent", "b", "events:consume send history")
            self.assertEqual(len(self.SUBSCRIPTION_ROUTES), 11)
            for label, actor in (("service", service), ("human", human), ("agent", agent_plain)):
                for method, path, body in self.SUBSCRIPTION_ROUTES:
                    with self.subTest(actor=label, method=method, path=path):
                        self.assertEqual(
                            self.http_response(actor, method, path, body),
                            (403, {"error": "scope_denied"}),
                        )
            for payload in (
                {"principal": "agent:other"},
                {"principal": "agent:a", "name": "delegated"},
                {"scope_kind": "app"},
                {"name": "app-scope", "scope_kind": "app"},
            ):
                with self.subTest(payload=payload):
                    self.assertEqual(
                        self.raw(agent_a, "POST", "/v1/subscriptions", payload),
                        (400, {"error": "invalid_request"}),
                    )
            status, sub_a = self.raw(agent_a, "POST", "/v1/subscriptions",
                                     {"name": "agent-a-sub", "start_mode": "head"})
            self.assertEqual(status, 201, sub_a)
            status, sub_b = self.raw(agent_b, "POST", "/v1/subscriptions",
                                     {"name": "agent-b-sub", "start_mode": "head"})
            self.assertEqual(status, 201, sub_b)
            event_id, lease_token = str(uuid.uuid4()), str(uuid.uuid4())
            hidden_requests = (
                ("GET", f"/v1/subscriptions/{sub_a['id']}", None),
                ("POST", f"/v1/subscriptions/{sub_a['id']}/delete", None),
                ("POST", f"/v1/subscriptions/{sub_a['id']}/lease", {}),
                ("POST", f"/v1/subscriptions/{sub_a['id']}/ack",
                 {"items": [{"event_id": event_id, "lease_token": lease_token}]}),
                ("POST", f"/v1/subscriptions/{sub_a['id']}/nack",
                 {"event_id": event_id, "lease_token": lease_token, "action": "retry"}),
                ("POST", f"/v1/subscriptions/{sub_a['id']}/extend",
                 {"event_id": event_id, "lease_token": lease_token}),
                ("GET", f"/v1/subscriptions/{sub_a['id']}/quarantine", None),
                ("POST", f"/v1/subscriptions/{sub_a['id']}/quarantine/{event_id}/requeue", None),
                ("POST", f"/v1/subscriptions/{sub_a['id']}/reset", {"start_mode": "head"}),
            )
            self.assertEqual(len(hidden_requests), 9)
            for method, path, payload in hidden_requests:
                with self.subTest(method=method, path=path):
                    self.assertEqual(
                        self.raw(agent_b, method, path, payload),
                        (404, {"error": "unavailable"}),
                    )
            self.assertEqual(agent_b.list_subscriptions(agent_b.token()),
                             {"subscriptions": [sub_b]})
            self.assertEqual(agent_a.get_subscription(agent_a.token(), sub_a["id"]), sub_a)
            room = service.provision("group", [
                {"kind": "human", "sub": "a"}, {"kind": "agent", "sub": "a"},
            ])
            agent_message = agent_a.send(room, "agent-attribution", "from the agent")
            self.assertEqual(agent_message["sender"], "agent:a")
            human_message = human.send(room, "human-attribution", "from the human")
            self.assertEqual(human_message["sender"], "human:a")
            self.assertEqual(sql(f"""
                SELECT sender FROM durable_events
                WHERE app='{app}' AND message_id='{agent_message["id"]}';
            """), "agent:a")
            self.denied(404, service.send, room, "service-send", "must deny", code="unavailable")
            self.assertEqual(agent_a.history(room), [agent_message, human_message])

    def test_subscription_lifecycle_idempotency_and_join_floor(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base:
            service = self.app_client(base, app, "service", "adapter",
                                      "provision members:write send history")
            human = self.app_client(base, app, "human", "a", "send history")
            bot = self.app_client(base, app, "agent", "bot", "events:consume send history")
            head_bot = self.app_client(base, app, "agent", "head-bot",
                                       "events:consume send history")
            r1 = service.provision("group", [
                {"kind": "human", "sub": "a"}, {"kind": "agent", "sub": "bot"},
            ])
            self.assertEqual(human.send(r1, "r1-1", "r1 one")["seq"], 1)
            self.assertEqual(human.send(r1, "r1-2", "r1 two")["seq"], 2)
            r2 = service.provision("group", [{"kind": "human", "sub": "a"}])
            self.assertEqual(human.send(r2, "r2-1", "r2 one")["seq"], 1)
            self.assertEqual(human.send(r2, "r2-2", "r2 two")["seq"], 2)
            self.assertIsNone(service.add_member(r2, kind="agent", sub="bot"))
            self.assertEqual(sql(f"""
                SELECT joined_seq FROM members
                WHERE app='{app}' AND conversation='{uuid.UUID(r2)}' AND principal='agent:bot';
            """), "2")
            self.assertEqual(human.send(r2, "r2-3", "r2 three")["seq"], 3)
            payload = {"name": "bot-inbox", "start_mode": "join_floor"}
            status, created = self.raw(bot, "POST", "/v1/subscriptions", payload)
            self.assertEqual(status, 201, created)
            self.assertEqual(set(created), {
                "id", "name", "principal", "scope_kind", "event_types", "start_mode",
                "start_seq", "created_head_seq", "scan_seq", "ack_seq", "trim_seq",
                "last_event_seq", "cursor_expired", "lag_events", "pending_count",
                "active_leases", "quarantined_count", "max_attempts",
                "default_visibility_ms", "created_at", "updated_at",
            })
            self.assertEqual(
                (created["principal"], created["scope_kind"], created["start_mode"],
                 created["event_types"], created["start_seq"], created["trim_seq"],
                 created["created_head_seq"], created["scan_seq"], created["ack_seq"],
                 created["last_event_seq"], created["cursor_expired"], created["lag_events"],
                 created["pending_count"], created["active_leases"], created["quarantined_count"],
                 created["max_attempts"], created["default_visibility_ms"]),
                ("agent:bot", "member", "join_floor",
                 ["conversation.deleted.v1", "member.added.v1", "member.removed.v1",
                  "message.created.v1", "message.redacted.v1"],
                 0, 0, 9, 0, 0, 9, False, 9, 0, 0, 0, 5, 30000),
            )
            status, repeated = self.raw(bot, "POST", "/v1/subscriptions", payload)
            self.assertEqual((status, repeated), (200, created))
            self.assertEqual(
                self.raw(bot, "POST", "/v1/subscriptions",
                         {"name": "bot-inbox", "start_mode": "head"}),
                (409, {"error": "key_conflict"}),
            )
            self.assertEqual(bot.list_subscriptions(bot.token()), {"subscriptions": [created]})
            self.assertEqual(bot.get_subscription(bot.token(), created["id"]), created)
            sub_id = created["id"]
            first = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(
                sorted((delivery["event_type"], delivery["conversation_id"], delivery["seq"])
                       for delivery in first["deliveries"]),
                sorted([("message.created.v1", r1, 1), ("message.created.v1", r2, 3)]),
            )
            self.assertEqual(first["scan_seq"], 9)
            self.ack_batch(bot, bot.token(), sub_id, first["deliveries"])
            second = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(
                [(delivery["event_type"], delivery["conversation_id"], delivery["seq"])
                 for delivery in second["deliveries"]],
                [("message.created.v1", r1, 2)],
            )
            self.assertEqual(second["deliveries"][0]["message"]["text"], "r1 two")
            self.ack_batch(bot, bot.token(), sub_id, second["deliveries"])
            self.assertEqual(bot.lease_deliveries(bot.token(), sub_id, limit=10)["deliveries"], [])
            drained = bot.get_subscription(bot.token(), sub_id)
            self.assertEqual(
                (drained["scan_seq"], drained["ack_seq"], drained["last_event_seq"],
                 drained["trim_seq"], drained["cursor_expired"], drained["lag_events"],
                 drained["pending_count"], drained["active_leases"], drained["quarantined_count"]),
                (9, 9, 9, 0, False, 0, 0, 0, 0),
            )
            r3 = service.provision("group", [{"kind": "human", "sub": "a"}])
            self.assertEqual(human.send(r3, "r3-1", "r3 before join")["seq"], 1)
            self.assertIsNone(service.add_member(r3, kind="agent", sub="bot"))
            self.assertEqual(sql(f"""
                SELECT joined_seq FROM members
                WHERE app='{app}' AND conversation='{uuid.UUID(r3)}' AND principal='agent:bot';
            """), "1")
            self.assertEqual(human.send(r3, "r3-2", "r3 after join")["seq"], 2)
            added = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(added["deliveries"]), 1)
            event = added["deliveries"][0]
            self.assertEqual(
                (event["event_type"], event["conversation_id"], event["conversation_kind"],
                 event["seq"], event["target_principal"]),
                ("member.added.v1", r3, "group", 1, "agent:bot"),
            )
            self.assertNotIn("message", event)
            self.ack_batch(bot, bot.token(), sub_id, added["deliveries"])
            after = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(
                [(delivery["event_type"], delivery["conversation_id"], delivery["seq"])
                 for delivery in after["deliveries"]],
                [("message.created.v1", r3, 2)],
            )
            self.assertEqual(after["deliveries"][0]["message"]["text"], "r3 after join")
            self.ack_batch(bot, bot.token(), sub_id, after["deliveries"])
            r4 = service.provision("group", [
                {"kind": "human", "sub": "a"}, {"kind": "agent", "sub": "head-bot"},
            ])
            self.assertEqual(human.send(r4, "r4-1", "r4 before head")["seq"], 1)
            status, head_sub = self.raw(head_bot, "POST", "/v1/subscriptions",
                                        {"name": "head-sub", "start_mode": "head"})
            self.assertEqual(status, 201, head_sub)
            head = head_sub["created_head_seq"]
            self.assertEqual(
                (head_sub["principal"], head_sub["start_mode"], head_sub["start_seq"],
                 head_sub["scan_seq"], head_sub["ack_seq"], head_sub["last_event_seq"],
                 head_sub["lag_events"], head_sub["pending_count"], head_sub["active_leases"]),
                ("agent:head-bot", "head", head, head, head, head, 0, 0, 0),
            )
            self.assertEqual(human.send(r4, "r4-2", "r4 after head")["seq"], 2)
            head_lease = head_bot.lease_deliveries(head_bot.token(), head_sub["id"], limit=10)
            self.assertEqual(
                [(delivery["event_type"], delivery["conversation_id"], delivery["seq"])
                 for delivery in head_lease["deliveries"]],
                [("message.created.v1", r4, 2)],
            )
            self.assertEqual(head_lease["deliveries"][0]["message"]["text"], "r4 after head")
            self.ack_batch(head_bot, head_bot.token(), head_sub["id"], head_lease["deliveries"])
            self.assertEqual(
                self.raw(head_bot, "POST", f"/v1/subscriptions/{head_sub['id']}/delete"),
                (204, None),
            )
            self.assertEqual(
                self.raw(head_bot, "POST", f"/v1/subscriptions/{head_sub['id']}/delete"),
                (404, {"error": "unavailable"}),
            )
            self.assertEqual(head_bot.list_subscriptions(head_bot.token()), {"subscriptions": []})
            self.assertEqual(bot.list_subscriptions(bot.token())["subscriptions"][0]["id"], sub_id)

    def test_crash_replay_dedupe_fencing_extend_nack_fifo_and_quarantine(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base:
            service = self.app_client(base, app, "service", "adapter", "provision")
            human = self.app_client(base, app, "human", "a", "send history")
            bot = self.app_client(base, app, "agent", "worker",
                                  "events:consume send history")
            members = [{"kind": "human", "sub": "a"}, {"kind": "agent", "sub": "worker"}]
            g1 = service.provision("group", members)
            human.send(g1, "m1", "first g1")
            human.send(g1, "m2", "second g1")
            g2 = service.provision("group", members)
            human.send(g2, "m3", "first g2")
            status, subscription = self.raw(
                bot, "POST", "/v1/subscriptions",
                {"name": "worker-inbox", "start_mode": "join_floor",
                 "max_attempts": 2, "default_visibility_ms": 120000},
            )
            self.assertEqual(status, 201, subscription)
            self.assertEqual((subscription["max_attempts"],
                              subscription["default_visibility_ms"]), (2, 120000))
            sub_id = subscription["id"]
            lease1 = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            by_room_seq = {
                (delivery["conversation_id"], delivery["seq"]): delivery
                for delivery in lease1["deliveries"]
            }
            self.assertEqual(set(by_room_seq), {(g1, 1), (g2, 1)})
            m1 = by_room_seq[(g1, 1)]
            m3 = by_room_seq[(g2, 1)]
            self.assertEqual((m1["event_type"], m1["message"]["text"]),
                             ("message.created.v1", "first g1"))
            self.assertEqual((m3["event_type"], m3["message"]["text"]),
                             ("message.created.v1", "first g2"))
            self.assertNotIn((g1, 2), by_room_seq)
            sql(f"""
                UPDATE consumer_deliveries SET leased_until = statement_timestamp() + interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{m1["event_id"]}';
            """)
            before_default = sql(f"""
                SELECT {sql_timestamp('leased_until')} FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{m1["event_id"]}';
            """)
            extended_default = bot.extend_delivery(
                bot.token(), sub_id, m1["event_id"], m1["lease_token"])
            self.assertEqual(extended_default["event_id"], m1["event_id"])
            self.assertGreater(extended_default["leased_until"], before_default)
            extended_explicit = bot.extend_delivery(
                bot.token(), sub_id, m1["event_id"], m1["lease_token"], visibility_ms=300000)
            self.assertGreater(extended_explicit["leased_until"],
                               extended_default["leased_until"])
            sql(f"""
                UPDATE consumer_deliveries SET leased_until = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{m1["event_id"]}';
            """)
            reclaimed = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(reclaimed["deliveries"], [])
            self.assertEqual(sql(f"""
                SELECT state, attempt_count, lease_token IS NULL, last_error_code,
                       next_attempt_at > updated_at
                FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{m1["event_id"]}';
            """), "pending|1|t|lease_timeout|t")
            sql(f"""
                UPDATE consumer_deliveries SET next_attempt_at = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{m1["event_id"]}';
            """)
            redelivery_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(redelivery_lease["deliveries"]), 1)
            m1_redelivery = redelivery_lease["deliveries"][0]
            self.assertEqual(
                (m1_redelivery["event_id"], m1_redelivery["attempt_count"],
                 m1_redelivery["lease_token"] != m1["lease_token"],
                 m1_redelivery["message"]["text"]),
                (m1["event_id"], 2, True, "first g1"),
            )
            for action in ("nack", "extend"):
                with self.subTest(stale=action):
                    with self.assertRaises(LeaseLostError) as lost:
                        if action == "nack":
                            bot.nack_delivery(bot.token(), sub_id, m1["event_id"],
                                              m1["lease_token"], action="retry")
                        else:
                            bot.extend_delivery(bot.token(), sub_id, m1["event_id"],
                                                m1["lease_token"], visibility_ms=120000)
                    self.assertEqual((lost.exception.status, lost.exception.code),
                                     (409, "lease_lost"))
            stale_ack = bot.ack_deliveries(
                bot.token(), sub_id,
                [{"event_id": m1["event_id"], "lease_token": m1["lease_token"]}],
            )
            self.assertEqual(stale_ack["results"],
                             [{"event_id": m1["event_id"], "status": "lease_lost"}])
            processed = {m1["event_id"]}
            fresh, duplicate = dedupe_deliveries(
                [m1_redelivery], lambda event_id: event_id in processed)
            self.assertEqual(fresh, [])
            self.assertEqual(duplicate, [m1_redelivery])
            first_ack = bot.ack_deliveries(
                bot.token(), sub_id,
                [{"event_id": m1["event_id"],
                  "lease_token": m1_redelivery["lease_token"]}],
            )
            self.assertEqual(first_ack["results"],
                             [{"event_id": m1["event_id"], "status": "acked"}])
            self.assertEqual(first_ack["ack_seq"], m1["event_seq"])
            repeat_ack = bot.ack_deliveries(
                bot.token(), sub_id,
                [{"event_id": m1["event_id"],
                  "lease_token": m1_redelivery["lease_token"]}],
            )
            self.assertEqual(repeat_ack["results"],
                             [{"event_id": m1["event_id"], "status": "already_acked"}])
            self.assertEqual(repeat_ack["ack_seq"], first_ack["ack_seq"])
            m3_ack = self.ack_batch(bot, bot.token(), sub_id, [m3])
            self.assertEqual(m3_ack["ack_seq"], first_ack["ack_seq"])
            m2_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(m2_lease["deliveries"]), 1)
            m2 = m2_lease["deliveries"][0]
            self.assertEqual(
                (m2["conversation_id"], m2["seq"], m2["attempt_count"],
                 m2["message"]["text"]),
                (g1, 2, 1, "second g1"),
            )
            retry = bot.nack_delivery(
                bot.token(), sub_id, m2["event_id"], m2["lease_token"],
                action="retry", retry_after_ms=60000, error_code="temp_err")
            self.assertEqual((retry["event_id"], retry["state"]),
                             (m2["event_id"], "pending"))
            self.assertEqual(retry["ack_seq"], first_ack["ack_seq"])
            self.assertEqual(sql(f"""
                SELECT state, attempt_count, last_error_code,
                       next_attempt_at > updated_at + interval '59 seconds'
                FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{m2["event_id"]}';
            """), "pending|1|temp_err|t")
            self.assertEqual(human.send(g1, "m2-next", "blocked behind retry")["seq"], 3)
            self.assertEqual(human.send(g2, "m4", "parallel room message")["seq"], 2)
            parallel = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(parallel["deliveries"]), 1)
            m4 = parallel["deliveries"][0]
            self.assertEqual(
                (m4["conversation_id"], m4["seq"], m4["event_type"],
                 m4["message"]["text"]),
                (g2, 2, "message.created.v1", "parallel room message"),
            )
            self.assertEqual(sql(f"""
                SELECT state FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND conversation='{uuid.UUID(g1)}'
                  AND seq=3 AND event_type='message.created.v1';
            """), "pending")
            self.ack_batch(bot, bot.token(), sub_id, [m4])
            sql(f"""
                UPDATE consumer_deliveries SET next_attempt_at = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{m2["event_id"]}';
            """)
            m2_second_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(m2_second_lease["deliveries"]), 1)
            m2_second = m2_second_lease["deliveries"][0]
            self.assertEqual(
                (m2_second["event_id"], m2_second["attempt_count"],
                 m2_second["conversation_id"], m2_second["seq"]),
                (m2["event_id"], 2, g1, 2),
            )
            quarantined = bot.nack_delivery(
                bot.token(), sub_id, m2["event_id"], m2_second["lease_token"],
                action="quarantine", error_code="poison_msg")
            self.assertEqual((quarantined["event_id"], quarantined["state"]),
                             (m2["event_id"], "quarantined"))
            self.assertGreater(quarantined["ack_seq"], m2_second["event_seq"])
            self.assertGreater(quarantined["ack_seq"], first_ack["ack_seq"])
            self.assertEqual(sql(f"""
                SELECT state, attempt_count, last_error_code, terminal_at IS NOT NULL
                FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{m2["event_id"]}';
            """), "quarantined|2|poison_msg|t")
            m2_next_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(m2_next_lease["deliveries"]), 1)
            m2_next = m2_next_lease["deliveries"][0]
            self.assertEqual(
                (m2_next["conversation_id"], m2_next["seq"], m2_next["attempt_count"],
                 m2_next["message"]["text"]),
                (g1, 3, 1, "blocked behind retry"),
            )
            sql(f"""
                UPDATE consumer_deliveries SET leased_until = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{m2_next["event_id"]}';
            """)
            self.assertEqual(bot.lease_deliveries(bot.token(), sub_id, limit=10)["deliveries"], [])
            self.assertEqual(sql(f"""
                SELECT state, attempt_count, last_error_code,
                       next_attempt_at > updated_at
                FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{m2_next["event_id"]}';
            """), "pending|1|lease_timeout|t")
            sql(f"""
                UPDATE consumer_deliveries SET next_attempt_at = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{m2_next["event_id"]}';
            """)
            attempt_two = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(attempt_two["deliveries"]), 1)
            m2_next_second = attempt_two["deliveries"][0]
            self.assertEqual((m2_next_second["event_id"], m2_next_second["attempt_count"]),
                             (m2_next["event_id"], 2))
            sql(f"""
                UPDATE consumer_deliveries SET leased_until = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{m2_next["event_id"]}';
            """)
            exhausted = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(exhausted["deliveries"], [])
            self.assertGreaterEqual(exhausted["ack_seq"], m2_next_second["event_seq"])
            self.assertEqual(sql(f"""
                SELECT state, attempt_count, last_error_code, terminal_at IS NOT NULL
                FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{m2_next["event_id"]}';
            """), "quarantined|2|lease_timeout_exhausted|t")
            subscription_state = bot.get_subscription(bot.token(), sub_id)
            self.assertEqual(
                (subscription_state["pending_count"], subscription_state["active_leases"],
                 subscription_state["quarantined_count"], subscription_state["cursor_expired"]),
                (0, 0, 2, False),
            )
            self.assertEqual(subscription_state["ack_seq"], subscription_state["scan_seq"])
            self.assertEqual(subscription_state["scan_seq"], subscription_state["last_event_seq"])
            page1 = bot.list_quarantine(bot.token(), sub_id, limit=1)
            self.assertEqual(len(page1["items"]), 1)
            self.assertIn("next_cursor", page1)
            first_item = page1["items"][0]
            self.assertEqual(set(first_item), {
                "event_id", "event_seq", "event_type", "conversation_id", "conversation_kind",
                "seq", "attempt_count", "requeue_count", "last_error_code",
                "event_created_at", "quarantined_at",
            })
            self.assertEqual(
                (first_item["event_id"], first_item["event_type"], first_item["last_error_code"],
                 first_item["attempt_count"]),
                (m2_next["event_id"], "message.created.v1", "lease_timeout_exhausted", 2),
            )
            self.assertNotIn("blocked behind retry", json.dumps(page1))
            page2 = bot.list_quarantine(bot.token(), sub_id, limit=1,
                                        cursor=page1["next_cursor"])
            self.assertEqual(len(page2["items"]), 1)
            self.assertNotIn("next_cursor", page2)
            second_item = page2["items"][0]
            self.assertEqual(
                (second_item["event_id"], second_item["last_error_code"],
                 second_item["attempt_count"]),
                (m2["event_id"], "poison_msg", 2),
            )
            self.assertNotIn("second g1", json.dumps(page2))
            with self.assertRaises(NotQuarantinedError) as not_quarantined:
                bot.requeue_delivery(bot.token(), sub_id, m4["event_id"])
            self.assertEqual((not_quarantined.exception.status,
                              not_quarantined.exception.code), (409, "not_quarantined"))
            before_requeue = bot.get_subscription(bot.token(), sub_id)
            self.assertIsNone(bot.requeue_delivery(bot.token(), sub_id, m2["event_id"]))
            after_requeue = bot.get_subscription(bot.token(), sub_id)
            self.assertEqual(after_requeue["ack_seq"], before_requeue["ack_seq"])
            self.assertEqual((after_requeue["pending_count"],
                              after_requeue["quarantined_count"]), (1, 1))
            self.assertEqual(sql(f"""
                SELECT state, attempt_count, requeue_count, requeued_from_terminal,
                       next_attempt_at IS NOT NULL, terminal_at IS NULL, last_error_code IS NULL
                FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{m2["event_id"]}';
            """), "pending|0|1|t|t|t|t")
            redelivered = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(redelivered["deliveries"]), 1)
            m2_redelivered = redelivered["deliveries"][0]
            self.assertEqual(
                (m2_redelivered["event_id"], m2_redelivered["conversation_id"],
                 m2_redelivered["seq"], m2_redelivered["attempt_count"],
                 m2_redelivered["message"]["text"]),
                (m2["event_id"], g1, 2, 1, "second g1"),
            )
            self.assertEqual(redelivered["ack_seq"], before_requeue["ack_seq"])
            ack_redelivered = self.ack_batch(bot, bot.token(), sub_id, [m2_redelivered])
            self.assertEqual(ack_redelivered["ack_seq"], before_requeue["ack_seq"])

    def test_live_revocation_rejoin_redaction_tombstone_and_group_delete(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base:
            service = self.app_client(
                base, app, "service", "adapter",
                "provision members:write conversations:delete send history",
            )
            human = self.app_client(base, app, "human", "a", "send history")
            bot = self.app_client(base, app, "agent", "bot", "events:consume send history")
            members = [{"kind": "human", "sub": "a"}, {"kind": "agent", "sub": "bot"}]
            room_t = service.provision("group", members + [{"kind": "human", "sub": "b"}])
            room_g1 = service.provision("group", members)
            room_g2 = service.provision("group", members)
            room_ga = service.provision("group", members)
            status, subscription = self.raw(
                bot, "POST", "/v1/subscriptions",
                {"name": "bot-stream", "start_mode": "join_floor"},
            )
            self.assertEqual(status, 201, subscription)
            sub_id = subscription["id"]
            self.assertEqual(subscription["created_head_seq"], 9)
            root = human.send(room_t, "t-root", "root")
            self.assertEqual(root["seq"], 1)
            secret_text = "secret body never leaked"
            secret = human.send(
                room_t, "t-secret", secret_text, reply_to_seq=1,
                mentions=[{"kind": "human", "sub": "b"}, {"kind": "agent", "sub": "bot"}],
                metadata={"tag": "secret-meta"},
            )
            self.assertEqual(secret["seq"], 2)
            tombstone = human.redact_message(room_t, 2)
            self.assertEqual(set(tombstone), {"id", "seq", "sender", "created_at", "redacted_at"})
            created_outbox_id, redacted_outbox_id = sql(f"""
                SELECT
                  (SELECT id FROM outbox WHERE app='{app}' AND conversation='{uuid.UUID(room_t)}'
                     AND seq=2 AND event_type='message.created.v1'),
                  (SELECT id FROM outbox WHERE app='{app}' AND conversation='{uuid.UUID(room_t)}'
                     AND seq=2 AND event_type='message.redacted.v1');
            """).split("|")
            first = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(first["deliveries"]), 1)
            root_delivery = first["deliveries"][0]
            self.assertEqual((root_delivery["event_type"], root_delivery["seq"]),
                             ("message.created.v1", 1))
            self.assertEqual(root_delivery["message"]["text"], "root")
            self.ack_batch(bot, bot.token(), sub_id, [root_delivery])
            created_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(created_lease["deliveries"]), 1)
            created_delivery = created_lease["deliveries"][0]
            self.assertEqual(
                (created_delivery["event_type"], created_delivery["seq"],
                 created_delivery["event_id"]),
                ("message.created.v1", 2, created_outbox_id.lower()),
            )
            self.assert_tombstone_delivery(created_delivery, tombstone, secret_text)
            self.ack_batch(bot, bot.token(), sub_id, [created_delivery])
            redacted_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(redacted_lease["deliveries"]), 1)
            redacted_delivery = redacted_lease["deliveries"][0]
            self.assertEqual(
                (redacted_delivery["event_type"], redacted_delivery["seq"],
                 redacted_delivery["event_id"]),
                ("message.redacted.v1", 2, redacted_outbox_id.lower()),
            )
            self.assert_tombstone_delivery(redacted_delivery, tombstone, secret_text)
            self.ack_batch(bot, bot.token(), sub_id, [redacted_delivery])
            g1_hold = human.send(room_g1, "g1-hold", "visible before removal")
            g1_secret = human.send(room_g1, "g1-secret", "must never leak")
            self.assertEqual((g1_hold["seq"], g1_secret["seq"]), (1, 2))
            g1_secret_event_id = sql(f"""
                SELECT event_id FROM durable_events
                WHERE app='{app}' AND message_id='{g1_secret["id"]}';
            """)
            g1_hold_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(g1_hold_lease["deliveries"]), 1)
            hold_delivery = g1_hold_lease["deliveries"][0]
            self.assertEqual(
                (hold_delivery["event_type"], hold_delivery["conversation_id"],
                 hold_delivery["seq"], hold_delivery["message"]["text"]),
                ("message.created.v1", room_g1, 1, "visible before removal"),
            )
            self.assertEqual(sql(f"""
                SELECT state FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{g1_secret_event_id}';
            """), "pending")
            self.assertIsNone(service.remove_member(room_g1, kind="agent", sub="bot"))
            self.ack_batch(bot, bot.token(), sub_id, [hold_delivery])
            revoked_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(revoked_lease["deliveries"]), 1)
            removed_delivery = revoked_lease["deliveries"][0]
            self.assertEqual(
                (removed_delivery["event_type"], removed_delivery["conversation_id"],
                 removed_delivery["conversation_kind"], removed_delivery["seq"],
                 removed_delivery["target_principal"]),
                ("member.removed.v1", room_g1, "group", 2, "agent:bot"),
            )
            self.assertNotIn("message", removed_delivery)
            self.assertNotIn("must never leak", json.dumps(revoked_lease))
            self.assertEqual(sql(f"""
                SELECT state, terminal_at IS NOT NULL FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND event_id='{g1_secret_event_id}';
            """), "revoked|t")
            self.ack_batch(bot, bot.token(), sub_id, [removed_delivery])
            away = human.send(room_g1, "g1-away", "while away")
            self.assertEqual(away["seq"], 3)
            self.assertIsNone(service.add_member(room_g1, kind="agent", sub="bot"))
            self.assertEqual(sql(f"""
                SELECT joined_seq FROM members
                WHERE app='{app}' AND conversation='{uuid.UUID(room_g1)}' AND principal='agent:bot';
            """), "3")
            rejoined = human.send(room_g1, "g1-after", "after rejoin")
            self.assertEqual(rejoined["seq"], 4)
            readd_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(readd_lease["deliveries"]), 1)
            readd_delivery = readd_lease["deliveries"][0]
            self.assertEqual(
                (readd_delivery["event_type"], readd_delivery["conversation_id"],
                 readd_delivery["conversation_kind"], readd_delivery["seq"],
                 readd_delivery["target_principal"]),
                ("member.added.v1", room_g1, "group", 3, "agent:bot"),
            )
            self.assertNotIn("message", readd_delivery)
            self.ack_batch(bot, bot.token(), sub_id, [readd_delivery])
            after_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(after_lease["deliveries"]), 1)
            after_delivery = after_lease["deliveries"][0]
            self.assertEqual(
                (after_delivery["event_type"], after_delivery["conversation_id"],
                 after_delivery["seq"], after_delivery["message"]["text"]),
                ("message.created.v1", room_g1, 4, "after rejoin"),
            )
            self.assertNotIn("while away", json.dumps(after_lease))
            self.ack_batch(bot, bot.token(), sub_id, [after_delivery])
            self.assertEqual(human.send(room_ga, "ga-anchor", "anchor")["seq"], 1)
            g2_secret_text = "group secret must never leak"
            self.assertEqual(human.send(room_g2, "g2-secret", g2_secret_text)["seq"], 1)
            anchor_lease = bot.lease_deliveries(bot.token(), sub_id, limit=1)
            self.assertEqual(len(anchor_lease["deliveries"]), 1)
            anchor_delivery = anchor_lease["deliveries"][0]
            self.assertEqual((anchor_delivery["conversation_id"], anchor_delivery["seq"]),
                             (room_ga, 1))
            self.assertTrue(anchor_lease["has_more"])
            self.assertEqual(sql(f"""
                SELECT state FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND conversation='{uuid.UUID(room_g2)}'
                  AND event_type='message.created.v1';
            """), "pending")
            self.assertIsNone(service.delete_group(room_g2))
            self.ack_batch(bot, bot.token(), sub_id, [anchor_delivery])
            deleted_lease = bot.lease_deliveries(bot.token(), sub_id, limit=10)
            self.assertEqual(len(deleted_lease["deliveries"]), 1)
            deleted_delivery = deleted_lease["deliveries"][0]
            self.assertEqual(
                (deleted_delivery["event_type"], deleted_delivery["conversation_id"],
                 deleted_delivery["conversation_kind"], deleted_delivery["seq"]),
                ("conversation.deleted.v1", room_g2, "group", 1),
            )
            self.assertNotIn("target_principal", deleted_delivery)
            self.assertNotIn("message", deleted_delivery)
            self.assertNotIn(g2_secret_text, json.dumps(deleted_lease))
            self.assertEqual(sql(f"""
                SELECT state, terminal_at IS NOT NULL FROM consumer_deliveries
                WHERE subscription_id='{sub_id}' AND conversation='{uuid.UUID(room_g2)}'
                  AND event_type='message.created.v1';
            """), "deleted|t")
            self.assertEqual(sql(f"""
                SELECT event_type, conversation_kind, seq FROM durable_events
                WHERE app='{app}' AND conversation='{uuid.UUID(room_g2)}'
                  AND event_type='conversation.deleted.v1';
            """), "conversation.deleted.v1|group|1")
            self.assertEqual(sql(f"""
                SELECT string_agg(t.principal, ',' ORDER BY t.principal)
                FROM durable_event_targets t
                JOIN durable_events e ON e.insert_order = t.insert_order
                WHERE e.app='{app}' AND e.conversation='{uuid.UUID(room_g2)}'
                  AND e.event_type='conversation.deleted.v1';
            """), "agent:bot,human:a")
            self.ack_batch(bot, bot.token(), sub_id, [deleted_delivery])

    def test_retention_sweep_cli_cursor_expired_and_reset(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base:
            service = self.app_client(base, app, "service", "adapter", "provision")
            human = self.app_client(base, app, "human", "a", "send history")
            lag = self.app_client(base, app, "agent", "lag", "events:consume send history")
            fresh = self.app_client(base, app, "agent", "fresh", "events:consume send history")
            room = service.provision("group", [
                {"kind": "human", "sub": "a"},
                {"kind": "agent", "sub": "lag"},
                {"kind": "agent", "sub": "fresh"},
            ])
            sql(f"""
                DELETE FROM app_event_streams WHERE app='{app}';
                DELETE FROM durable_events WHERE app='{app}';
            """)
            status, lag_sub = self.raw(
                lag, "POST", "/v1/subscriptions",
                {"name": "lag-sub", "start_mode": "head", "default_visibility_ms": 300000},
            )
            self.assertEqual(status, 201, lag_sub)
            status, fresh_sub = self.raw(
                fresh, "POST", "/v1/subscriptions",
                {"name": "fresh-sub", "start_mode": "head",
                 "default_visibility_ms": 300000},
            )
            self.assertEqual(status, 201, fresh_sub)
            self.assertEqual((lag_sub["scan_seq"], lag_sub["ack_seq"],
                              lag_sub["last_event_seq"], lag_sub["trim_seq"]),
                             (0, 0, 0, 0))
            self.assertEqual((fresh_sub["scan_seq"], fresh_sub["ack_seq"],
                              fresh_sub["last_event_seq"], fresh_sub["trim_seq"]),
                             (0, 0, 0, 0))
            for index in (1, 2):
                self.assertEqual(human.send(room, f"e{index}", f"event {index}")["seq"], index)
            lag_lease = lag.lease_deliveries(lag.token(), lag_sub["id"], limit=10)
            self.assertEqual(
                [(delivery["seq"], delivery["message"]["text"])
                 for delivery in lag_lease["deliveries"]],
                [(1, "event 1")],
            )
            lag_inflight = lag_lease["deliveries"][0]
            lag_state = lag.get_subscription(lag.token(), lag_sub["id"])
            self.assertEqual(
                (lag_state["scan_seq"], lag_state["ack_seq"], lag_state["last_event_seq"],
                 lag_state["pending_count"], lag_state["active_leases"]),
                (2, 0, 2, 1, 1),
            )
            for index in (3, 4):
                self.assertEqual(human.send(room, f"e{index}", f"event {index}")["seq"], index)
            fresh_seen = []
            for _ in range(10):
                lease = fresh.lease_deliveries(fresh.token(), fresh_sub["id"], limit=10)
                if not lease["deliveries"]:
                    break
                fresh_seen.extend(lease["deliveries"])
                self.ack_batch(fresh, fresh.token(), fresh_sub["id"], lease["deliveries"])
            else:
                self.fail("fresh subscription did not drain")
            self.assertEqual([delivery["seq"] for delivery in fresh_seen], [1, 2, 3, 4])
            fresh_state = fresh.get_subscription(fresh.token(), fresh_sub["id"])
            self.assertEqual(
                (fresh_state["scan_seq"], fresh_state["ack_seq"], fresh_state["last_event_seq"],
                 fresh_state["pending_count"], fresh_state["active_leases"]),
                (4, 4, 4, 0, 0),
            )
            sql(f"""
                UPDATE durable_events SET created_at = statement_timestamp() - interval '8 days'
                WHERE app='{app}' AND event_seq IN (1, 3, 4);
            """)
            summary1 = self.run_sweep(app)
            self.assertEqual(summary1["events_deleted"], 1)
            self.assertEqual(summary1["trim_seq"], 1)
            self.assertEqual(sql(
                f"SELECT trim_seq FROM app_event_streams WHERE app='{app}';"), "1")
            self.assertEqual(
                sql(f"SELECT event_seq FROM durable_events WHERE app='{app}' ORDER BY event_seq;"
                    ).splitlines(),
                ["2", "3", "4"],
            )
            self.assertEqual(sql(f"""
                SELECT count(*), string_agg(body, ',' ORDER BY seq) FROM messages
                WHERE app='{app}';
            """), "4|event 1,event 2,event 3,event 4")
            self.assertEqual(sql(f"""
                SELECT count(*) FROM consumer_subscriptions
                WHERE app='{app}' AND scan_seq < (SELECT trim_seq FROM app_event_streams WHERE app='{app}');
            """), "0")
            sql(f"""
                UPDATE durable_events SET created_at = statement_timestamp() - interval '8 days'
                WHERE app='{app}' AND event_seq = 2;
            """)
            summary2 = self.run_sweep(app)
            self.assertEqual(summary2["events_deleted"], 3)
            self.assertEqual(summary2["trim_seq"], 4)
            self.assertEqual(sql(f"SELECT trim_seq FROM app_event_streams WHERE app='{app}';"), "4")
            self.assertEqual(sql(f"SELECT count(*) FROM durable_events WHERE app='{app}';"), "0")
            self.assertEqual(sql(f"""
                SELECT count(*), string_agg(body, ',' ORDER BY seq) FROM messages
                WHERE app='{app}';
            """), "4|event 1,event 2,event 3,event 4")
            with self.assertRaises(CursorExpiredError) as expired:
                lag.lease_deliveries(lag.token(), lag_sub["id"])
            self.assertEqual((expired.exception.status, expired.exception.code),
                             (410, "cursor_expired"))
            lag_state = lag.get_subscription(lag.token(), lag_sub["id"])
            self.assertTrue(lag_state["cursor_expired"])
            self.assertEqual((lag_state["scan_seq"], lag_state["trim_seq"]), (2, 4))
            self.assertGreater(lag_state["trim_seq"], lag_state["scan_seq"])
            extended = lag.extend_delivery(
                lag.token(), lag_sub["id"], lag_inflight["event_id"],
                lag_inflight["lease_token"])
            self.assertEqual(extended["event_id"], lag_inflight["event_id"])
            self.assertIn("leased_until", extended)
            acked = self.ack_batch(lag, lag.token(), lag_sub["id"], [lag_inflight])
            self.assertEqual(acked["results"],
                             [{"event_id": lag_inflight["event_id"], "status": "acked"}])
            reset = lag.reset_subscription(lag.token(), lag_sub["id"], "head")
            self.assertEqual(
                (reset["start_mode"], reset["start_seq"], reset["created_head_seq"],
                 reset["scan_seq"], reset["ack_seq"], reset["trim_seq"],
                 reset["last_event_seq"], reset["cursor_expired"], reset["pending_count"],
                 reset["active_leases"], reset["quarantined_count"]),
                ("head", 4, 4, 4, 4, 4, 4, False, 0, 0, 0),
            )
            self.assertEqual(sql(f"""
                SELECT count(*) FROM consumer_deliveries WHERE subscription_id='{lag_sub["id"]}';
            """), "0")
            self.assertEqual(human.send(room, "e5", "event 5")["seq"], 5)
            after_reset = lag.lease_deliveries(lag.token(), lag_sub["id"], limit=10)
            self.assertEqual(
                [(delivery["seq"], delivery["message"]["text"])
                 for delivery in after_reset["deliveries"]],
                [(5, "event 5")],
            )
            self.assertEqual(human.send(room, "e6", "event 6")["seq"], 6)
            self.assertEqual(lag.lease_deliveries(lag.token(), lag_sub["id"], limit=10)["deliveries"], [])
            self.assertEqual(sql(f"""
                SELECT state, count(*) FROM consumer_deliveries
                WHERE subscription_id='{lag_sub["id"]}' GROUP BY state ORDER BY state;
            """).splitlines(), ["leased|1", "pending|1"])
            sql(f"""
                UPDATE consumer_deliveries
                SET terminal_at = statement_timestamp() - interval '8 days'
                WHERE app='{app}' AND state IN ('acked', 'quarantined', 'revoked', 'deleted');
            """)
            summary3 = self.run_sweep(app)
            self.assertEqual(summary3["deliveries_deleted"], 4)
            self.assertEqual(sql(f"""
                SELECT count(*) FROM consumer_deliveries WHERE subscription_id='{fresh_sub["id"]}';
            """), "0")
            self.assertEqual(sql(f"""
                SELECT state, count(*) FROM consumer_deliveries
                WHERE subscription_id='{lag_sub["id"]}' GROUP BY state ORDER BY state;
            """).splitlines(), ["leased|1", "pending|1"])
            self.assertEqual(sql(f"""
                SELECT count(*) FROM consumer_deliveries
                WHERE app='{app}' AND state IN ('pending', 'leased') AND terminal_at IS NULL;
            """), "2")
            self.assertEqual(sql(f"""
                SELECT count(*) FROM consumer_deliveries WHERE app='{app}' AND state='acked';
            """), "0")

    def test_python_durable_consumer_runner_and_label_free_metrics(self):
        app = self.new_app()
        with self.disposable_api(app=app) as base, self.disposable_worker(
            app=app,
            extra_env={"EVENT_RETENTION_TTL": "0", "DELIVERY_RETENTION_TTL": "0"},
        ) as (_, worker_base):
            service = self.app_client(base, app, "service", "adapter", "provision")
            human = self.app_client(base, app, "human", "a", "send history")
            runner_token_actor = self.app_client(
                base, app, "agent", "runner", "events:consume send history")
            room = service.provision("group", [
                {"kind": "human", "sub": "a"},
                {"kind": "agent", "sub": "runner"},
            ])
            status, subscription = self.raw(
                runner_token_actor, "POST", "/v1/subscriptions",
                {"name": "runner-sub", "start_mode": "join_floor"},
            )
            self.assertEqual(status, 201, subscription)
            sub_id = subscription["id"]
            runner_token = runner_token_actor.token()
            self.assertEqual(human.send(room, "first", "first durable")["seq"], 1)
            first_lease = runner_token_actor.lease_deliveries(runner_token, sub_id, limit=10)
            self.assertEqual(len(first_lease["deliveries"]), 1)
            crashed_delivery = first_lease["deliveries"][0]
            e1 = crashed_delivery["event_id"]
            self.assertEqual(crashed_delivery["message"]["text"], "first durable")
            sql(f"""
                UPDATE consumer_deliveries SET leased_until = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{e1}';
            """)
            self.assertEqual(
                runner_token_actor.lease_deliveries(runner_token, sub_id, limit=10)["deliveries"],
                [],
            )
            sql(f"""
                UPDATE consumer_deliveries SET next_attempt_at = statement_timestamp() - interval '1 second'
                WHERE subscription_id='{sub_id}' AND event_id='{e1}';
            """)
            self.assertEqual(human.send(room, "second", "second durable")["seq"], 2)

            spy_calls = []
            spy_lock = threading.Lock()
            extend_seen = threading.Event()

            class SpyClient:
                def __init__(self, inner):
                    self.inner = inner

                def lease_deliveries(self, *args, **kwargs):
                    result = self.inner.lease_deliveries(*args, **kwargs)
                    with spy_lock:
                        spy_calls.append("lease")
                    return result

                def extend_delivery(self, *args, **kwargs):
                    result = self.inner.extend_delivery(*args, **kwargs)
                    with spy_lock:
                        spy_calls.append("extend")
                    extend_seen.set()
                    return result

                def ack_deliveries(self, *args, **kwargs):
                    result = self.inner.ack_deliveries(*args, **kwargs)
                    with spy_lock:
                        spy_calls.append("ack")
                    return result

                def nack_delivery(self, *args, **kwargs):
                    result = self.inner.nack_delivery(*args, **kwargs)
                    with spy_lock:
                        spy_calls.append("nack")
                    return result

            inner_client = Client(base, lambda: runner_token)
            spy = SpyClient(inner_client)
            processed = {e1}
            seen_batches = []

            def on_batch(batch):
                fresh, duplicate = dedupe_deliveries(
                    batch, lambda event_id: event_id in processed)
                seen_batches.append(([delivery["event_id"] for delivery in fresh],
                                     [delivery["event_id"] for delivery in duplicate]))
                self.assertTrue(extend_seen.wait(timeout=15),
                                "consumer heartbeat extend did not reach the live API")
                for delivery in fresh:
                    processed.add(delivery["event_id"])
                return None

            consumer = DurableConsumer(
                spy, sub_id, lambda: runner_token, on_batch,
                limit=10, visibility_ms=180000, heartbeat_interval=0.02,
                ack_retry_delay=0.0,
            )
            def run_consumer_once():
                spy_calls.clear()
                extend_seen.clear()
                summary = consumer.run_once()
                self.assertEqual(
                    (summary["leased"], summary["acked"], summary["nacked"],
                     summary["lease_lost"], summary["unknown"]), (1, 1, 0, 0, 0))
                with spy_lock:
                    calls = list(spy_calls)
                self.assertEqual(calls[0], "lease")
                self.assertIn("extend", calls)
                self.assertEqual(calls[-1], "ack")
                self.assertLess(max(i for i, call in enumerate(calls) if call == "extend"),
                                calls.index("ack"))
                self.assertEqual(calls.count("ack"), 1)
                self.assertNotIn("nack", calls)
                return summary

            run_consumer_once()
            self.assertEqual(seen_batches[0], ([], [e1]))
            run_consumer_once()
            self.assertEqual(len(seen_batches), 2)
            fresh_ids, duplicate_ids = seen_batches[1]
            self.assertEqual(len(fresh_ids), 1)
            self.assertEqual(duplicate_ids, [])
            e2 = fresh_ids[0]
            self.assertNotEqual(e2, e1)
            self.assertEqual(processed, {e1, e2})
            delivery_rows = sql(f"""
                SELECT event_id, state, attempt_count, acked_lease_token IS NOT NULL
                FROM consumer_deliveries WHERE subscription_id='{sub_id}' ORDER BY event_seq;
            """).splitlines()
            self.assertEqual(delivery_rows, [f"{e1}|acked|2|t", f"{e2}|acked|1|t"])
            lag_agent = self.app_client(
                base, app, "agent", "lag-runner", "events:consume send history")
            status, lag_sub = self.raw(
                lag_agent, "POST", "/v1/subscriptions",
                {"name": "lag-runner-sub", "start_mode": "head"},
            )
            self.assertEqual(status, 201, lag_sub)
            lag_scan_seq = lag_sub["scan_seq"]
            room2 = service.provision("group", [
                {"kind": "human", "sub": "a"},
                {"kind": "agent", "sub": "lag-runner"},
            ])
            self.assertEqual(human.send(room2, "lag-msg", "trigger expiry")["seq"], 1)
            sql(f"""
                UPDATE durable_events SET created_at = statement_timestamp() - interval '8 days'
                WHERE app='{app}';
            """)
            sweep = self.run_sweep(app)
            self.assertGreaterEqual(sweep["events_deleted"], 1)
            self.assertGreater(sweep["trim_seq"], lag_scan_seq)
            lag_state = lag_agent.get_subscription(lag_agent.token(), lag_sub["id"])
            self.assertTrue(lag_state["cursor_expired"])
            self.assertGreater(lag_state["trim_seq"], lag_state["scan_seq"])
            errors = []
            unknown_batches = []
            consumer_lag_token = lag_agent.token()
            expired_consumer = DurableConsumer(
                Client(base, lambda: consumer_lag_token), lag_sub["id"],
                lambda: consumer_lag_token, unknown_batches.append,
                on_error=errors.append, poll_interval=60.0,
            )
            with self.assertRaises(CursorExpiredError) as expired:
                expired_consumer.run_forever()
            self.assertEqual((expired.exception.status, expired.exception.code),
                             (410, "cursor_expired"))
            self.assertEqual(errors, [])
            self.assertEqual(unknown_batches, [])
            preserved = lag_agent.get_subscription(lag_agent.token(), lag_sub["id"])
            self.assertTrue(preserved["cursor_expired"])
            self.assertEqual(preserved["scan_seq"], lag_scan_seq)

            api_metrics, api_body = self.metrics_with_body(base)
            worker_metrics, worker_body = self.metrics_with_body(worker_base)
            for name in self.CONSUMER_COUNTERS + self.CONSUMER_GAUGES:
                self.assertIn(name, api_metrics)
            for name in self.RETENTION_METRICS:
                self.assertIn(name, worker_metrics)
                self.assertEqual(worker_metrics[name], 0)
            self.assertGreaterEqual(api_metrics["messaging_consumer_leases_total"], 4)
            self.assertGreaterEqual(api_metrics["messaging_consumer_extends_total"], 2)
            self.assertGreaterEqual(api_metrics["messaging_consumer_acks_total"], 2)
            self.assertEqual(api_metrics["messaging_consumer_reclaimed_retry_total"], 1)
            self.assertEqual(api_metrics["messaging_consumer_cursor_expired_total"], 1)
            self.assertEqual(api_metrics["messaging_consumer_subscriptions"], 2)
            self.assertEqual(api_metrics["messaging_consumer_expired_subscriptions"], 2)
            self.assertEqual(api_metrics["messaging_consumer_unsequenced_events"], 0)
            self.assertEqual(api_metrics["messaging_consumer_active_leases"], 0)
            self.assertEqual(api_metrics["messaging_consumer_quarantined_events"], 0)
            self.assertGreater(api_metrics["messaging_consumer_lag_events"], 0)
            parsed_routes = {}
            for key, value in api_metrics.items():
                match = re.fullmatch(
                    r'messaging_api_requests_total\{route="([^"]+)",status="([^"]+)"\}',
                    key,
                )
                if match:
                    parsed_routes[(match.group(1), match.group(2))] = value
            self.assertEqual({route for route, _ in parsed_routes}, set(self.API_ROUTES))
            self.assertEqual({status for _, status in parsed_routes}, {"2xx", "4xx", "5xx"})
            self.assertEqual(len(parsed_routes), len(self.API_ROUTES) * 3)
            for route in self.DURABLE_ROUTES:
                for status_class in ("2xx", "4xx", "5xx"):
                    self.assertIn((route, status_class), parsed_routes)
            self.assertIn("410", next(
                line for line in api_body.splitlines()
                if line.startswith("# HELP messaging_client_errors_total")))
            self.assert_label_free(api_body)
            self.assert_label_free(worker_body)
            self.assertNotIn(app, api_body)
            self.assertNotIn(app, worker_body)

    def assert_label_free(self, body):
        forbidden = {"app", "principal", "subscription", "conversation", "event", "error"}
        allowed = {"role", "route", "status", "kind", "le"}
        for line in body.splitlines():
            if not line or line.startswith("#") or "{" not in line:
                continue
            self.assertFalse(
                line.startswith(("messaging_consumer_", "messaging_retention_")),
                f"consumer/retention metric must be strictly label-free: {line!r}",
            )
            labels = line.split("{", 1)[1].split("}", 1)[0]
            keys = set(re.findall(r'([A-Za-z_][A-Za-z0-9_]*)="', labels))
            self.assertFalse(keys & forbidden, f"forbidden metrics label in {line!r}")
            self.assertLessEqual(keys, allowed, f"unexpected metrics label in {line!r}")


class CORSIntegrationTest(PostgresMessagingTests):
    ORIGIN = "https://h5.campusly.test"
    PREFLIGHT_VARY = "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
    OPS_PATHS = ("/healthz", "/readyz", "/metrics")
    DISALLOWED = (
        "https://evil.campusly.test", "http://h5.campusly.test", "https://h5.campusly.test:8443",
        "https://h5.campusly.test:443", "https://h5.campusly.test/", "https://h5.campusly.test.evil.test",
        "HTTPS://h5.campusly.test", "https://H5.campusly.test", "null", "*", "",
    )

    @staticmethod
    def request(base, method, path, headers=(), body=None):
        """Raw request, so duplicate Origin headers and response headers stay visible."""
        parts = urlsplit(base)
        connection = http.client.HTTPConnection(parts.hostname, parts.port, timeout=10)
        try:
            connection.putrequest(method, path)
            for name, value in headers:
                connection.putheader(name, value)
            if body is not None:
                connection.putheader("Content-Length", str(len(body)))
            connection.endheaders(body)
            response = connection.getresponse()
            payload = response.read()
            return response.status, response.headers, json.loads(payload) if payload.startswith(b"{") else payload
        finally:
            connection.close()

    def bearer(self, scopes="send history leave", kind="human", subject=None):
        token = self.signed_client(kind, subject or self.subject, scopes).token()
        return ("Authorization", "Bearer " + token)

    def setUp(self):
        self.subject = f"cors-{uuid.uuid4().hex[:10]}"
        self.room = self.signed_client("service", "adapter", "provision").provision(
            "group", [dict(kind="human", sub=self.subject)])
        self.messages = f"/v1/conversations/{self.room}/messages"

    def preflight(self, base, origins=(ORIGIN,), method="POST", headers="Authorization, Content-Type",
                  path=None):
        sent = [("Origin", origin) for origin in origins]
        sent.append(("Access-Control-Request-Method", method))
        if headers is not None:
            sent.append(("Access-Control-Request-Headers", headers))
        return self.request(base, "OPTIONS", path or self.messages, sent)

    def send_from(self, base, origins, key):
        body = json.dumps(dict(client_key=key, text="from a browser")).encode()
        headers = [self.bearer(), ("Content-Type", "application/json")]
        headers += [("Origin", origin) for origin in origins]
        return self.request(base, "POST", self.messages, headers, body)

    def assert_forbidden(self, response, vary="Origin"):
        status, headers, body = response
        self.assertEqual((status, body), (403, {"error": "forbidden"}))
        self.assertEqual(headers.get_all("Vary"), [vary])
        self.assertEqual(headers.get_all("Cache-Control"), ["no-store"])
        self.assertEqual([name for name in headers if name.lower().startswith("access-control-")], [])

    def assert_granted(self, response, status, code=None):
        actual, headers, body = response
        self.assertEqual(actual, status, body)
        if code is not None:
            self.assertEqual(body, {"error": code})
        self.assertEqual(headers.get_all("Access-Control-Allow-Origin"), [self.ORIGIN])
        self.assertEqual(headers.get_all("Vary"), ["Origin"])
        self.assertEqual(headers.get_all("Cache-Control"), ["no-store"])
        self.assertIsNone(headers.get("Access-Control-Allow-Credentials"))

    def test_default_api_rejects_every_present_origin(self):
        status, headers, body = self.request(self.base, "GET", "/v1/conversations", [self.bearer()])
        self.assertEqual((status, len(body["conversations"])), (200, 1))
        self.assertEqual(headers.get_all("Vary"), ["Origin"])
        self.assertIsNone(headers.get("Access-Control-Allow-Origin"))
        for origin in (self.ORIGIN, "http://localhost:3000", self.base, "null", ""):
            with self.subTest(origin=origin):
                self.assert_forbidden(self.request(
                    self.base, "GET", "/v1/conversations", [self.bearer(), ("Origin", origin)]))
                self.assert_forbidden(self.send_from(self.base, [origin], "blocked"))
        self.assert_forbidden(self.preflight(self.base))
        for path in self.OPS_PATHS:
            with self.subTest(path=path):
                self.assertEqual(self.request(self.base, "GET", path)[0], 200)
                self.assert_forbidden(self.request(self.base, "GET", path, [("Origin", self.ORIGIN)]))
        self.assertEqual(sql(f"SELECT last_seq FROM conversations WHERE app='demo' AND id='{self.room}';"), "0")

    def test_allowlisted_origin(self):
        with self.disposable_api(extra_env={"CORS_ALLOWED_ORIGINS": self.ORIGIN}) as base:
            with self.subTest("preflight"):
                for method, requested in (("POST", "Authorization, Content-Type"), ("GET", None),
                                          ("POST", "authorization,content-type,ACCEPT"), ("GET", "Authorization")):
                    status, headers, body = self.preflight(base, method=method, headers=requested)
                    self.assertEqual((status, body), (204, b""))
                    for name, value in (
                        ("Access-Control-Allow-Origin", self.ORIGIN),
                        ("Access-Control-Allow-Methods", "GET, POST"),
                        ("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept"),
                        ("Access-Control-Max-Age", "600"),
                        ("Vary", self.PREFLIGHT_VARY),
                        ("Cache-Control", "no-store"),
                    ):
                        self.assertEqual(headers.get_all(name), [value], name)
                    self.assertIsNone(headers.get("Access-Control-Allow-Credentials"))
            for method, requested in (("DELETE", None), ("PUT", None), ("post", None), ("POST", "X-Custom"),
                                      ("POST", "Authorization, X-Custom")):
                with self.subTest(method=method, requested=requested):
                    self.assert_forbidden(self.preflight(base, method=method, headers=requested),
                                          vary=self.PREFLIGHT_VARY)
            with self.subTest("non-preflight OPTIONS"):
                for path in ("/v1/conversations", self.messages):
                    response = self.request(base, "OPTIONS", path, [("Origin", self.ORIGIN)])
                    self.assert_granted(response, 405, "method_not_allowed")
                    allowed = {method.strip() for method in response[1]["Allow"].split(",")}
                    self.assertLessEqual({"GET", "POST"}, allowed)

            disallowed = [[origin] for origin in self.DISALLOWED]
            disallowed += [[self.ORIGIN, self.ORIGIN], [self.ORIGIN, "https://evil.campusly.test"]]
            for i, origins in enumerate(disallowed):
                with self.subTest(origins=origins):
                    self.assert_forbidden(self.request(
                        base, "GET", "/v1/conversations",
                        [self.bearer(), *(("Origin", origin) for origin in origins)]))
                    self.assert_forbidden(self.preflight(base, origins=origins))
                    self.assert_forbidden(self.send_from(base, origins, f"blocked-{i}"))
            self.assertEqual(sql(
                f"SELECT last_seq FROM conversations WHERE app='demo' AND id='{self.room}';"), "0")

            for path in self.OPS_PATHS:
                with self.subTest(path=path):
                    self.assertEqual(self.request(base, "GET", path)[0], 200)
                    self.assert_forbidden(self.request(base, "GET", path, [("Origin", self.ORIGIN)]))
                    self.assert_forbidden(self.preflight(base, path=path))

            origin = ("Origin", self.ORIGIN)
            with self.subTest("success and error responses stay readable by the browser"):
                self.assert_granted(self.send_from(base, [self.ORIGIN], "cors-1"), 200)
                self.assert_granted(
                    self.request(base, "GET", "/v1/conversations", [self.bearer(), origin]), 200)
                self.assert_granted(self.request(
                    base, "GET", "/v1/conversations?limit=0", [self.bearer(), origin]), 400, "invalid_request")
                self.assert_granted(
                    self.request(base, "GET", "/v1/conversations", [origin]), 401, "invalid_credential")
                self.assert_granted(self.request(
                    base, "GET", "/v1/conversations", [self.bearer("send"), origin]), 403, "scope_denied")
                for path in (f"/v1/conversations/{uuid.uuid4()}/messages", "/v1/unknown"):
                    self.assert_granted(
                        self.request(base, "GET", path, [self.bearer(), origin]), 404, "unavailable")
                changed = json.dumps(dict(client_key="cors-1", text="changed")).encode()
                self.assert_granted(self.request(
                    base, "POST", self.messages, [self.bearer(), origin], changed), 409, "key_conflict")
                room_uuid = uuid.UUID(self.room)
                sql(f"ALTER TABLE outbox ADD CONSTRAINT test_reject CHECK(conversation <> '{room_uuid}') NOT VALID")
                try:
                    self.assert_granted(
                        self.send_from(base, [self.ORIGIN], "cors-503"), 503, "storage_unavailable")
                finally:
                    sql("ALTER TABLE outbox DROP CONSTRAINT IF EXISTS test_reject")
                self.assert_granted(self.request(
                    base, "POST", f"/v1/conversations/{self.room}/leave", [self.bearer(), origin]), 204)
            # Non-browser clients send no Origin and are unaffected.
            status, headers, _ = self.request(base, "GET", "/v1/conversations", [self.bearer()])
            self.assertEqual((status, headers.get("Access-Control-Allow-Origin")), (200, None))

    def test_invalid_allowlist_stops_startup(self):
        command = COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", "CORS_ALLOWED_ORIGINS", "api"]
        for value in ("https://evil-marker.test/path", "https://user:secret-marker@evil-marker.test",
                      "https://evil-marker.test?q=1", "https://evil-marker.test,", "*"):
            with self.subTest(value=value):
                res = subprocess.run(command, env={**os.environ, "CORS_ALLOWED_ORIGINS": value},
                                     capture_output=True, text=True, timeout=45)
                self.assertNotEqual(res.returncode, 0)
                self.assertTrue(any(
                    entry.get("reason") == "invalid CORS_ALLOWED_ORIGINS"
                    and entry.get("category") == "config_error"
                    for entry in parse_json_logs(res.stderr)
                ), res.stderr)
                for leaked in ("evil-marker", "secret-marker"):
                    self.assertNotIn(leaked, res.stdout + res.stderr)


class TypeScriptSDKLiveIntegrationTest(PostgresMessagingTests):
    ALLOWED_ORIGIN = "https://app.example.com"
    DISALLOWED_ORIGIN = "https://evil.example.com"

    def test_typescript_sdk_and_origin_enforcement_live(self):
        app = LiveEdgeIntegrationTest.new_app()
        try:
            with self.disposable_api(
                app=app,
                extra_env={"CORS_ALLOWED_ORIGINS": self.ALLOWED_ORIGIN},
            ) as api_base, self.disposable_worker(
                app=app,
                extra_env={"OUTBOX_POLL_INTERVAL": "25ms"},
            ), LiveEdgeIntegrationTest.disposable_edge(
                LiveEdgeIntegrationTest,
                app=app,
                extra_env={"WS_ALLOWED_ORIGINS": self.ALLOWED_ORIGIN},
            ) as (_, ws_url, _):
                env = {
                    **os.environ,
                    "LIVE_API_URL": api_base,
                    "LIVE_WS_URL": ws_url,
                    "LIVE_ALLOWED_ORIGIN": self.ALLOWED_ORIGIN,
                    "LIVE_DISALLOWED_ORIGIN": self.DISALLOWED_ORIGIN,
                    "LIVE_APP_ID": app,
                    "LIVE_ISSUER": "local-dev",
                    "LIVE_SIGNING_KEY_FILE": str(ROOT / ".local/issuer/signing.key"),
                    "LIVE_PUBLIC_KEYS_FILE": str(ROOT / ".local/issuer/public.json"),
                }
                result = subprocess.run(
                    ["node", str(ROOT / "sdk/ts/test/live_verify.mjs")],
                    cwd=str(ROOT),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=90,
                )
                self.assertEqual(
                    result.returncode,
                    0,
                    f"live_verify.mjs failed (rc={result.returncode}):\n"
                    f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}",
                )
                self.assertIn(
                    "PASS TypeScript SDK and CORS/Origin live verification complete",
                    result.stdout,
                )
        finally:
            LiveEdgeIntegrationTest.cleanup_app(app)


def tearDownModule():
    # Check fixture cleanup while the database still exists inside the verifier.
    leaked = sql("""
        SELECT 'trigger:' || tgname FROM pg_trigger WHERE tgname = 'test_gate_write'
        UNION ALL SELECT 'function:' || proname FROM pg_proc
            WHERE proname IN ('test_gate_write','test_gate_history')
        UNION ALL SELECT 'policy:' || policyname FROM pg_policies
            WHERE policyname IN ('test_history_default','test_history_snapshot')
        UNION ALL SELECT 'constraint:' || conname FROM pg_constraint WHERE conname = 'test_reject'
        UNION ALL SELECT 'database:' || datname FROM pg_database WHERE datname ~ '^scratch_[0-9a-f]{12}$'
        UNION ALL SELECT 'rls:members' FROM pg_class
            WHERE oid='public.members'::regclass AND (relrowsecurity OR relforcerowsecurity);
    """)
    if leaked:
        raise AssertionError(f"PostgreSQL integration fixtures were not cleaned up:\n{leaked}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
