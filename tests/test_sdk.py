"""Unit tests for the synchronous v1 reference client (no network, no external deps).

Stubs Client.http.open to exercise the real Client.request serialization, URL
quoting, headers, 204 -> None, HTTPError -> MessagingError(status, code), and
URLError preservation, plus the group-lifecycle, discovery, provisioning-key
and invitation methods.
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
        self.assertNotIn("client_key", self.body_of(client))

        client.http.respond(200, b'{"id": "room-2"}')
        client.provision("group", [{"kind": "human", "sub": "a", "role": "manager"}])
        self.assertEqual(self.body_of(client)["members"],
                         [{"kind": "human", "sub": "a", "role": "manager"}])

    def test_provision_client_key_none_k1_and_empty(self):
        client = self.make_client()
        members = [{"kind": "human", "sub": "a"}]

        client.http.respond(200, b'{"id": "room-none"}')
        self.assertEqual(client.provision("group", members, client_key=None), "room-none")
        self.assertEqual(self.body_of(client), {
            "kind": "group",
            "visibility": "private",
            "admission": "managed",
            "members": members,
        })

        client.http.respond(200, b'{"id": "room-k1"}')
        self.assertEqual(client.provision("group", members, client_key="k1"), "room-k1")
        self.assertEqual(self.body_of(client)["client_key"], "k1")

        # An explicit empty key is transmitted, not treated as omitted; the
        # server owns the 400 invalid_request decision.
        client.http.respond(200, b'{"id": "room-empty"}')
        self.assertEqual(client.provision("group", members, client_key=""), "room-empty")
        self.assertEqual(self.body_of(client)["client_key"], "")


class DiscoverTest(ClientTest):
    def test_discover_defaults_and_returns_full_envelope(self):
        client = self.make_client()
        payload = {
            "conversations": [{
                "id": "room-1", "kind": "group", "visibility": "public",
                "admission": "open", "created_at": "2026-12-04T12:00:00.123456Z",
            }],
            "next_cursor": "next",
        }
        client.http.respond(200, json.dumps(payload).encode("utf-8"))
        self.assertEqual(client.discover(), payload)
        req = self.last(client)
        self.assertEqual(req.get_method(), "GET")
        self.assertEqual(req.full_url,
                         "http://example.test/v1/discover/conversations?limit=50")
        self.assertIsNone(req.data)

    def test_discover_cursor_admission_and_url_encoding(self):
        client = self.make_client()
        client.http.respond(200, b'{"conversations": []}')
        self.assertEqual(
            client.discover(limit=10, cursor="a+b/c=", admission="managed"),
            {"conversations": []},
        )
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/discover/conversations"
            "?limit=10&cursor=a%2Bb%2Fc%3D&admission=managed",
        )

    def test_discover_admission_without_cursor_omits_cursor(self):
        client = self.make_client()
        client.http.respond(200, b'{"conversations": []}')
        client.discover(admission="open")
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/discover/conversations?limit=50&admission=open",
        )


class CreateInvitationTest(ClientTest):
    def test_create_without_ttl_and_returns_invitation(self):
        client = self.make_client()
        payload = {
            "id": "inv-1", "conversation_id": "room-1",
            "inviter": "service:app", "invitee": "human:a.b-c",
            "status": "pending", "created_at": "2026-12-04T12:00:00.123456Z",
            "expires_at": "2026-12-05T12:00:00.123456Z",
        }
        client.http.respond(200, json.dumps(payload).encode("utf-8"))
        self.assertEqual(
            client.create_invitation("room-1", kind="human", sub="a.b-c"), payload)
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url,
                         "http://example.test/v1/conversations/room-1/invitations")
        self.assertEqual(self.body_of(client), {"kind": "human", "sub": "a.b-c"})

    def test_create_transmits_ttl_seconds_including_zero(self):
        client = self.make_client()
        for ttl in (3600, 0):
            client.http.respond(200, b'{"id": "inv-1"}')
            client.create_invitation("room-1", kind="agent", sub="a", ttl_seconds=ttl)
            self.assertEqual(
                self.body_of(client),
                {"kind": "agent", "sub": "a", "ttl_seconds": ttl},
            )

    def test_create_edge_subjects_stay_in_body(self):
        client = self.make_client()
        for subject in (".", ".."):
            client.http.respond(200, b'{"id": "inv-1"}')
            client.create_invitation("room-1", kind="human", sub=subject)
            req = self.last(client)
            self.assertEqual(req.full_url,
                             "http://example.test/v1/conversations/room-1/invitations")
            self.assertEqual(self.body_of(client), {"kind": "human", "sub": subject})


class ListRoomInvitationsTest(ClientTest):
    def test_default_and_cursor_pages_with_room_quoting(self):
        client = self.make_client()
        payload = {"invitations": [], "next_cursor": "n2"}
        client.http.respond(200, json.dumps(payload).encode("utf-8"))
        self.assertEqual(client.list_room_invitations("room-1"), payload)
        self.assertEqual(self.last(client).get_method(), "GET")
        self.assertEqual(self.last(client).full_url,
                         "http://example.test/v1/conversations/room-1/invitations?limit=50")
        self.assertIsNone(self.last(client).data)

        client.http.respond(200, b'{"invitations": []}')
        client.list_room_invitations("a/b c", limit=2, cursor="x+y/z=")
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/conversations/a%2Fb%20c/invitations"
            "?limit=2&cursor=x%2By%2Fz%3D",
        )


class RevokeInvitationTest(ClientTest):
    def test_empty_body_204_and_both_path_segments_quoted(self):
        client = self.make_client()
        client.http.respond(204, None)
        self.assertIsNone(client.revoke_invitation("a/b c", "i/d 1"))
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(
            req.full_url,
            "http://example.test/v1/conversations/a%2Fb%20c/invitations/i%2Fd%201/revoke",
        )
        self.assertIsNone(req.data)


class ListInvitationsTest(ClientTest):
    def test_default_and_cursor_pages(self):
        client = self.make_client()
        payload = {"invitations": []}
        client.http.respond(200, json.dumps(payload).encode("utf-8"))
        self.assertEqual(client.list_invitations(), payload)
        self.assertEqual(self.last(client).get_method(), "GET")
        self.assertEqual(self.last(client).full_url,
                         "http://example.test/v1/invitations?limit=50")
        self.assertIsNone(self.last(client).data)

        client.http.respond(200, b'{"invitations": []}')
        client.list_invitations(limit=3, cursor="a+b/c=")
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/invitations?limit=3&cursor=a%2Bb%2Fc%3D",
        )


class AcceptInvitationTest(ClientTest):
    def test_empty_body_returns_invitation_and_quotes_id(self):
        client = self.make_client()
        payload = {
            "id": "inv-1", "conversation_id": "room-1",
            "inviter": "service:app", "invitee": "human:a",
            "status": "accepted", "created_at": "2026-12-04T12:00:00.123456Z",
            "expires_at": "2026-12-05T12:00:00.123456Z",
            "resolved_at": "2026-12-04T12:01:00.123456Z",
        }
        client.http.respond(200, json.dumps(payload).encode("utf-8"))
        self.assertEqual(client.accept_invitation("i/d 1"), payload)
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url,
                         "http://example.test/v1/invitations/i%2Fd%201/accept")
        self.assertIsNone(req.data)


class DeclineInvitationTest(ClientTest):
    def test_empty_body_204_and_quotes_id(self):
        client = self.make_client()
        client.http.respond(204, None)
        self.assertIsNone(client.decline_invitation("i/d 1"))
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url,
                         "http://example.test/v1/invitations/i%2Fd%201/decline")
        self.assertIsNone(req.data)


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

    def test_new_invitation_error_codes(self):
        for code in ("already_member", "invite_pending"):
            client = self.make_client()
            client.http.error(409, json.dumps({"error": code}).encode("utf-8"))
            with self.assertRaises(MessagingError) as ctx:
                client.create_invitation("room-1", kind="human", sub="a")
            self.assertEqual((ctx.exception.status, ctx.exception.code), (409, code))

        client = self.make_client()
        client.http.error(409, json.dumps({"error": "invite_accepted"}).encode("utf-8"))
        with self.assertRaises(MessagingError) as ctx:
            client.revoke_invitation("room-1", "inv-1")
        self.assertEqual((ctx.exception.status, ctx.exception.code), (409, "invite_accepted"))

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
