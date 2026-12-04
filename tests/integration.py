"""Focused F0 checks against the disposable Compose project created by verify.sh."""
from concurrent.futures import ThreadPoolExecutor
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
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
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
PSQL = COMPOSE + ["exec", "-T", "db", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                  "-U", "postgres", "-d", "messaging"]


def sql(query, timeout=10):
    return subprocess.check_output(PSQL, input=query, text=True, timeout=timeout).strip()


class Foundation(unittest.TestCase):
    base = BASE

    def signed_client(self, kind, subject, scopes):
        signed = client(kind, subject, scopes)
        signed.base = self.base
        return signed

    def setUp(self):
        self.provisioner = self.signed_client("service", "adapter", "provision")
        self.alice = self.signed_client("human", "a", "join send history provision")
        self.agent = self.signed_client("agent", "a", "join send history")
        self.outsider = self.signed_client("human", "other", "join send history")
        self.members = [dict(kind="human", sub="a"), dict(kind="agent", sub="a")]
        self.room = self.provisioner.provision("group", self.members)

    def denied(self, status, fn, *args):
        with self.assertRaises(MessagingError) as error:
            fn(*args)
        self.assertEqual(status, error.exception.status)

    def test_identity_and_membership(self):
        self.denied(403, self.alice.provision, "group", self.members)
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
        command = COMPOSE + ["run", "--rm", "--no-deps", "migrate"]
        with ThreadPoolExecutor(max_workers=2) as pool:
            runs = [pool.submit(subprocess.run, command, check=True, timeout=45) for _ in range(2)]
            for run in runs:
                self.assertEqual(run.result().returncode, 0)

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
        Foundation.base = self.alice.base = "http://127.0.0.1:" + port
        ready(self.alice.base)
        self.assertEqual([m], self.alice.history(self.room))
        self.assertEqual(m, self.alice.send(self.room, "retry", "recover"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
