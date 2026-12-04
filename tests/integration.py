"""Messaging integration checks against the disposable Compose project in verify.sh."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
from select import select
import subprocess
import sys
from time import monotonic, sleep
import unittest
import uuid
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from smoke import BASE, client, ready
from messaging import MessagingError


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


def sql(query, timeout=10, database="messaging"):
    return subprocess.check_output(psql_cmd(database), input=query, text=True, timeout=timeout).strip()


def messaging_password():
    env_path = ROOT / ".local" / "dev.env"
    for line in env_path.read_text(encoding="utf-8").splitlines():
        key, sep, value = line.partition("=")
        if sep and key.strip() == "MESSAGING_PASSWORD":
            return value.strip()
    raise RuntimeError("MESSAGING_PASSWORD not found in .local/dev.env")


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

            self.assert_schema_v2(scratch_db)

            tables = sql(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name IN ('conversations','members','messages','outbox') "
                "ORDER BY table_name;",
                database=scratch_db,
            ).splitlines()
            self.assertEqual(tables, ["conversations", "members", "messages", "outbox"])
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def test_legacy_schema_backfill(self):
        scratch_db = f"scratch_{uuid.uuid4().hex[:12]}"
        direct, open_group, managed_group = (uuid.uuid4() for _ in range(3))
        foundation_sql = (ROOT / "migrations" / "001_foundation.sql").read_text(encoding="utf-8")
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

            env = {**os.environ, "DATABASE_URL": scratch_database_url(scratch_db)}
            run = COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", "DATABASE_URL"]
            api = subprocess.run(
                run + ["api"],
                env=env, capture_output=True, text=True, timeout=45,
            )
            self.assertNotEqual(api.returncode, 0)
            self.assertTrue(
                any(
                    entry.get("reason") == "database compatibility check failed"
                    and entry.get("category") == "unsupported_schema"
                    and entry.get("migration_version") == 1
                    for entry in parse_json_logs(api.stderr)
                ),
                f"expected unsupported_schema migration_version=1 log, got: {api.stderr}",
            )

            upgraded_versions = None
            for _ in range(2):
                res = subprocess.run(
                    run + ["migrate"], env=env, capture_output=True, text=True, timeout=45,
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assert_schema_v2(scratch_db)
                self.assertEqual(self.legacy_rows(scratch_db), before)
                versions = sql(
                    "SELECT version, checksum, applied_at FROM schema_versions ORDER BY version;",
                    database=scratch_db,
                )
                if upgraded_versions is None:
                    upgraded_versions = versions
                else:
                    self.assertEqual(versions, upgraded_versions)
        finally:
            sql(f"DROP DATABASE IF EXISTS {scratch_db} WITH (FORCE);", database="postgres")

    def assert_schema_v2(self, database):
        names = ("001_foundation.sql", "002_group_manager_lookup.sql")
        expected = [
            f"{version}|{hashlib.sha256((ROOT / 'migrations' / name).read_bytes()).hexdigest()}|t"
            for version, name in enumerate(names, start=1)
        ]
        rows = sql(
            "SELECT version, checksum, applied_at IS NOT NULL FROM schema_versions ORDER BY version;",
            database=database,
        ).splitlines()
        self.assertEqual(rows, expected)
        index = sql("""
            SELECT indexdef FROM pg_indexes WHERE schemaname='public'
              AND tablename='members' AND indexname='members_group_manager_lookup';
        """, database=database)
        self.assertTrue(
            index.endswith("USING btree (app, conversation, principal) WHERE (role = 'manager'::text)"),
            index,
        )

    @staticmethod
    def legacy_rows(database):
        return {
            table: [
                json.loads(row) for row in sql(
                    f"SELECT to_jsonb(t) FROM {table} AS t ORDER BY {order};", database=database,
                ).splitlines()
            ]
            for table, order in (
                ("conversations", "app,id"), ("members", "app,conversation,principal"),
                ("messages", "app,conversation,seq"), ("outbox", "app,conversation,seq"),
            )
        }

    def test_startup_compatibility_gate(self):
        try:
            sql("INSERT INTO schema_versions(version) VALUES (999)")
            res = subprocess.run(
                COMPOSE + ["run", "--rm", "--no-deps", "-T", "api"],
                capture_output=True, text=True, timeout=30,
            )
        finally:
            sql("DELETE FROM schema_versions WHERE version = 999")
        self.assertNotEqual(res.returncode, 0)
        entries = parse_json_logs(res.stderr)
        self.assertTrue(
            any(
                entry.get("reason") == "database compatibility check failed"
                and entry.get("category") == "unsupported_schema"
                and entry.get("migration_version") == 999
                for entry in entries
            ),
            f"expected unsupported_schema migration_version=999 log in stderr, got: {res.stderr}",
        )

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


class GroupLifecycle(MessagingTests):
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

    def roles(self, room, app="demo"):
        rows = sql(f"""
            SELECT principal,role FROM members WHERE app='{app}' AND conversation='{uuid.UUID(room)}'
            ORDER BY principal;
        """).splitlines()
        return dict(row.split("|") for row in rows)

    def assert_stream(self, room, messages, keys):
        room = uuid.UUID(room)
        self.assertEqual(len(messages), len(keys))
        expected = [dict(message, client_key=key) for message, key in zip(messages, keys)]
        count, stored, outbox = sql(f"""
            SELECT last_seq FROM conversations WHERE app='demo' AND id='{room}';
            SELECT COALESCE(json_agg(row_to_json(m) ORDER BY seq), '[]') FROM (
                SELECT id,seq,sender,client_key,body AS text FROM messages
                WHERE app='demo' AND conversation='{room}'
            ) m;
            SELECT COALESCE(json_agg(json_build_array(seq,event_type,published_at) ORDER BY seq), '[]')
            FROM outbox WHERE app='demo' AND conversation='{room}';
        """).splitlines()
        self.assertEqual(int(count), len(messages))
        self.assertEqual(json.loads(stored), expected)
        self.assertEqual(
            json.loads(outbox), [[seq, "message.created.v1", None] for seq in range(1, len(messages) + 1)],
        )

    @staticmethod
    def response(actor, room, endpoint, data=None, method="POST"):
        # Keep the actual status for the race assertions. The SDK unwraps successful responses.
        body = None if data is None else json.dumps(data).encode()
        headers = {"Authorization": "Bearer " + actor.token(), "Content-Type": "application/json"}
        req = Request(actor.base + actor.path(room) + "/" + endpoint, body, headers, method=method)
        try:
            response = actor.http.open(req, timeout=10)
        except HTTPError as error:
            response = error
        with response:
            return response.status, None if response.status == 204 else json.load(response)

    @contextmanager
    def advisory_gate(self):
        # The controller has no row locks. Ending its transaction releases only the test gate.
        with subprocess.Popen(PSQL, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as controller:
            try:
                controller.stdin.write(f"""
                    BEGIN;
                    SET LOCAL statement_timeout = '4s';
                    SET LOCAL idle_in_transaction_session_timeout = '12s';
                    DO $$ BEGIN PERFORM pg_advisory_xact_lock({ADVISORY_GATE}); END $$;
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

    def ordered_writes(self, room, table, operation, first, second):
        # Pause the first request inside its write statement, after its conversation lock.
        row = "OLD" if operation == "DELETE" else "NEW"
        room = uuid.UUID(room)
        sql(f"""
            BEGIN;
            CREATE FUNCTION test_gate_write() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock({ADVISORY_GATE});
                RETURN {row};
            END $$;
            CREATE TRIGGER test_gate_write BEFORE {operation} ON {table}
            FOR EACH ROW WHEN ({row}.app='demo' AND {row}.conversation='{room}')
            EXECUTE FUNCTION test_gate_write();
            COMMIT;
        """)
        try:
            # The inner context releases the gate before the pool waits for either request.
            with ThreadPoolExecutor(max_workers=2) as pool:
                with self.advisory_gate() as controller:
                    first_request = pool.submit(first)
                    first_backend = self.wait_at_gate(controller, first_request)
                    second_request = pool.submit(second)
                    self.waiting_backend(
                        first_backend, second_request,
                        "wait_event IN ('transactionid','tuple') "
                        "AND query LIKE 'SELECT % FROM conversations % FOR UPDATE'",
                        "second HTTP backend did not wait for the first conversation row lock",
                    )
                    self.assertFalse(first_request.done())
                return first_request.result(timeout=5), second_request.result(timeout=5)
        finally:
            sql(f"DROP TRIGGER IF EXISTS test_gate_write ON {table}; DROP FUNCTION IF EXISTS test_gate_write();")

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
                self.assertEqual(history.result(timeout=5), (200, {"messages": [before]}))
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
