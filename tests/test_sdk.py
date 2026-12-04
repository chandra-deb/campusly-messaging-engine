"""Unit tests for the synchronous v1 reference client (no network, no external deps).

Stubs Client.http.open to exercise the real Client.request serialization, URL
quoting, headers, 204 -> None, HTTPError -> MessagingError(status, code), and
URLError preservation, plus the new group-lifecycle methods.
"""
import io
import json
import sys
import unittest
from pathlib import Path
from urllib.error import HTTPError, URLError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))

from messaging import Client, MessagingError  # noqa: E402


class FakeReply:
    """A minimal response object usable as a context manager by json.load/reply.status."""

    def __init__(self, status, payload=None):
        self.status = status
        self._payload = payload

    def read(self):
        return self._payload if self._payload is not None else b""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def http_error(status, body):
    return HTTPError("http://example.test", status, "status", {}, io.BytesIO(body))


class FakeHTTP:
    """Stands in for Client.http (an OpenerDirector); records every open() call."""

    def __init__(self):
        self.calls = []
        self._queue = []

    def respond(self, status, payload):
        self._queue.append(("reply", FakeReply(status, payload)))

    def error(self, status, body):
        self._queue.append(("error", http_error(status, body)))

    def network(self, reason="offline"):
        self._queue.append(("network", URLError(reason)))

    def open(self, request, timeout=None):
        self.calls.append(request)
        kind, value = self._queue.pop(0)
        if kind == "reply":
            return value
        raise value  # error or network exception


class ClientTest(unittest.TestCase):
    def make_client(self):
        client = Client("http://example.test", lambda: "tok")
        client.http = FakeHTTP()
        return client

    def last(self, client):
        return client.http.calls[-1]

    def body_of(self, client):
        req = self.last(client)
        return json.loads(req.data.decode("utf-8")) if req.data else None

    @staticmethod
    def header(req, name):
        for key, value in req.header_items():
            if key.lower() == name.lower():
                return value
        return None


class ProvisionTest(ClientTest):
    def test_provision_f0_format_and_group_role(self):
        client = self.make_client()
        client.http.respond(200, b'{"id": "room-1"}')
        room = client.provision("group", [
            {"kind": "human", "sub": "a"}, {"kind": "agent", "sub": "a"},
        ])
        self.assertEqual(room, "room-1")
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, "http://example.test/v1/conversations")
        self.assertEqual(self.body_of(client), {
            "kind": "group",
            "visibility": "private",
            "admission": "managed",
            "members": [{"kind": "human", "sub": "a"}, {"kind": "agent", "sub": "a"}],
        })

        client.http.respond(200, b'{"id": "room-2"}')
        client.provision("group", [{"kind": "human", "sub": "a", "role": "manager"}])
        self.assertEqual(self.body_of(client)["members"],
                         [{"kind": "human", "sub": "a", "role": "manager"}])


class LeaveTest(ClientTest):
    def test_leave_posts_to_leave_and_returns_none_on_204(self):
        client = self.make_client()
        client.http.respond(204, None)
        result = client.leave("room-1")
        self.assertIsNone(result)
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, "http://example.test/v1/conversations/room-1/leave")
        self.assertIsNone(req.data)


class RemoveMemberTest(ClientTest):
    def test_remove_member_exact_body_and_kind(self):
        client = self.make_client()
        client.http.respond(204, None)
        self.assertIsNone(client.remove_member("room-1", kind="human", sub="a.b-c"))
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, "http://example.test/v1/conversations/room-1/members/remove")
        self.assertEqual(self.body_of(client), {"kind": "human", "sub": "a.b-c"})

        # Same subject with a different kind is a distinct principal in the body.
        client.http.respond(204, None)
        client.remove_member("room-1", kind="human", sub="same")
        self.assertEqual(self.body_of(client), {"kind": "human", "sub": "same"})
        client.http.respond(204, None)
        client.remove_member("room-1", kind="agent", sub="same")
        self.assertEqual(self.body_of(client), {"kind": "agent", "sub": "same"})

    def test_remove_member_edge_subjects_stay_in_body(self):
        client = self.make_client()
        for subject in (".", ".."):
            client.http.respond(204, None)
            client.remove_member("room-1", kind="human", sub=subject)
            req = self.last(client)
            self.assertEqual(req.full_url,
                             "http://example.test/v1/conversations/room-1/members/remove")
            self.assertEqual(self.body_of(client), {"kind": "human", "sub": subject})


class SetMemberRoleTest(ClientTest):
    def test_set_member_role_exact_body(self):
        client = self.make_client()
        client.http.respond(204, None)
        self.assertIsNone(client.set_member_role("room-1", kind="human", sub="a", role="manager"))
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, "http://example.test/v1/conversations/room-1/members/role")
        self.assertEqual(self.body_of(client), {"kind": "human", "sub": "a", "role": "manager"})


class SerializationTest(ClientTest):
    def test_headers_and_url_quoting(self):
        client = self.make_client()
        client.http.respond(204, None)
        client.leave("a/b c")
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, "http://example.test/v1/conversations/a%2Fb%20c/leave")
        self.assertEqual(self.header(req, "Authorization"), "Bearer tok")
        self.assertEqual(self.header(req, "Content-Type"), "application/json")
        self.assertIsNone(req.data)


class ErrorTest(ClientTest):
    def test_http_error_decodes_into_messaging_error(self):
        for status, code in ((409, "last_manager"), (409, "key_conflict"),
                             (404, "unavailable"), (403, "scope_denied")):
            client = self.make_client()
            client.http.error(status, json.dumps({"error": code}).encode("utf-8"))
            with self.assertRaises(MessagingError) as ctx:
                client.leave("room-1")
            self.assertEqual((ctx.exception.status, ctx.exception.code), (status, code))

    def test_malformed_error_body_falls_back_to_http_error(self):
        client = self.make_client()
        client.http.error(500, b"<html>not json</html>")
        with self.assertRaises(MessagingError) as ctx:
            client.leave("room-1")
        self.assertEqual((ctx.exception.status, ctx.exception.code), (500, "http_error"))

    def test_network_urlerror_is_not_wrapped(self):
        client = self.make_client()
        client.http.network("connection refused")
        with self.assertRaises(URLError) as ctx:
            client.leave("room-1")
        self.assertNotIsInstance(ctx.exception, MessagingError)


if __name__ == "__main__":
    unittest.main(verbosity=2)
