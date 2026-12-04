"""Focused F0 checks against the disposable Compose project created by verify.sh."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import re
import subprocess
import sys
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from smoke import BASE, client, ready
from urllib.request import urlopen, Request
from urllib.error import HTTPError
from messaging import MessagingError

PROJECT = os.environ["COMPOSE_PROJECT_NAME"]
if not re.fullmatch(r"msg-f0-[0-9a-f]{16}", PROJECT):
    raise RuntimeError("integration faults require the disposable verifier")
COMPOSE = ["docker", "compose", "--env-file", ".local/dev.env", "-p", PROJECT]


def sql(query):
    return subprocess.check_output(COMPOSE + ["exec", "-T", "db", "psql", "-XAt",
                                   "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "messaging"],
                                   input=query, text=True).strip()


class Foundation(unittest.TestCase):
    def setUp(self):
        self.provisioner = client("service", "adapter", "provision")
        self.alice = client("human", "a", "join send history provision")
        self.agent = client("agent", "a", "join send history")
        self.outsider = client("human", "other", "join send history")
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
            m = client(kinds[0], "first", "send").send(room, "k", "hi")
            self.assertEqual([m], client(kinds[1], "second", "history").history(room))
            self.denied(404, self.outsider.join, room)
        self.denied(400, self.provisioner.provision, "direct", self.members[:1])
        self.denied(400, self.provisioner.provision, "direct", [self.members[0]] * 2)
        self.denied(400, self.provisioner.provision, "direct", self.members, "public")

    def test_open_admission(self):
        for visibility in ("public", "private"):
            room = self.provisioner.provision("group", self.members, visibility, "open")
            self.denied(404, self.outsider.history, room)
            self.outsider.join(room)
            self.outsider.join(room)
            self.assertEqual([], self.outsider.history(room))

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
            with urlopen(BASE + path, timeout=2) as response:
                self.assertEqual(response.status, 200)
                if path == "/metrics":
                    self.assertIn(b"messaging_requests_total", response.read())
        with self.assertRaises(HTTPError) as rejected:
            urlopen(Request(BASE + "/v1/conversations", data=b"{}"), timeout=2)
        with rejected.exception as response:
            self.assertEqual(response.code, 401)

    def test_outbox_rollback_restart_and_schema(self):
        room = uuid.UUID(self.room)
        sql(f"ALTER TABLE outbox ADD CONSTRAINT test_reject CHECK(conversation <> '{room}')")
        try:
            self.denied(503, self.alice.send, self.room, "retry", "recover")
            self.assertEqual([], self.alice.history(self.room))
        finally:
            sql("ALTER TABLE outbox DROP CONSTRAINT test_reject")
        m = self.alice.send(self.room, "retry", "recover")
        self.assertEqual(m["seq"], 1)
        subprocess.run(COMPOSE + ["run", "--rm", "--no-deps", "migrate"], check=True)
        subprocess.run(COMPOSE + ["restart", "api"], check=True)
        # Docker may assign a new ephemeral host port on restart.
        port = subprocess.check_output(COMPOSE + ["port", "api", "8090"], text=True).strip().rsplit(":", 1)[1]
        self.alice.base = "http://127.0.0.1:" + port
        ready(self.alice.base)
        self.assertEqual([m], self.alice.history(self.room))
        self.assertEqual(m, self.alice.send(self.room, "retry", "recover"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
