"""Unit tests for the synchronous v1 reference client (no external deps).

Stubs Client.http.open to exercise the real Client.request serialization, URL
quoting, headers, 204 -> None, HTTPError -> MessagingError(status, code), and
URLError preservation, plus the group-lifecycle, discovery, provisioning-key
and invitation methods. The F2.2 tests run an in-process stdlib RFC 6455 mock
server and a threaded history server to exercise the pure-stdlib WebSocket
client, LiveSubscription and RoomSyncer catch-up/reconnect engine.
"""
import base64
import collections
import hashlib
import io
import json
import socket
import struct
import sys
import threading
import time
try:
    import tomllib
except ModuleNotFoundError:
    tomllib = None
import unittest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))

from messaging import (  # noqa: E402
    Client, CursorExpiredError, DurableConsumer, KNOWN_DURABLE_EVENT_TYPES,
    LeaseLostError, LiveSubscription, MessagingError, NotQuarantinedError,
    RoomSyncer, SyncGapError, WebSocketClosed, WebSocketConnection,
    WebSocketError, WS_CLOSE_ADMISSION_INVALID, WS_CLOSE_AUTH_FAILED,
    WS_CLOSE_CONNECTION_LIMIT, WS_CLOSE_NOT_AUTHORIZED,
    WS_CLOSE_SERVICE_RESTART, WS_CLOSE_SLOW_CONSUMER, WS_CLOSE_UNAVAILABLE,
    dedupe_deliveries,
)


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


WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
CONVERSATION = "11111111-1111-4111-8111-111111111111"


class ServerPeer:
    """The server side of one accepted socket, with a persistent read buffer."""

    def __init__(self, sock, buffer=b"", request=None):
        self.sock = sock
        self.buffer = bytearray(buffer)
        self.request = request or {}
        self.closed = False

    def read_exact(self, size, deadline):
        while len(self.buffer) < size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("server read timed out")
            self.sock.settimeout(remaining)
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("client closed")
            self.buffer.extend(chunk)
        result = bytes(self.buffer[:size])
        del self.buffer[:size]
        return result

    def recv_frame(self, timeout=5.0):
        deadline = time.monotonic() + timeout
        return read_client_frame_with_deadline(self, deadline)

    def recv_text(self, timeout=5.0):
        _, opcode, payload = self.recv_frame(timeout)
        if opcode != 0x1:
            raise AssertionError(f"expected text frame, got opcode {opcode}")
        return payload.decode("utf-8")

    def send_frame(self, opcode, payload=b"", fin=True, masked=False):
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        first = (0x80 if fin else 0) | (opcode & 0x0F)
        length = len(payload)
        if length < 126:
            header = bytes((first, length))
        elif length < 65536:
            header = bytes((first, 126)) + struct.pack("!H", length)
        else:
            header = bytes((first, 127)) + struct.pack("!Q", length)
        if masked:
            mask = b"\x01\x02\x03\x04"
            header = bytes((header[0], header[1] | 0x80)) + header[2:]
            payload = bytes(byte ^ mask[index & 3] for index, byte in enumerate(payload))
            self.sock.sendall(header + mask + payload)
        else:
            self.sock.sendall(header + payload)

    def send_text(self, text):
        self.send_frame(0x1, text.encode("utf-8"))

    def close(self, code=1000, reason=""):
        try:
            self.send_frame(0x8, struct.pack("!H", int(code)) + reason.encode("utf-8"))
        except OSError:
            pass

    def abort(self):
        self.closed = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def read_client_frame_with_deadline(peer, deadline):
    header = peer.read_exact(2, deadline)
    first, second = header[0], header[1]
    fin = bool(first & 0x80)
    opcode = first & 0x0F
    if first & 0x70:
        raise AssertionError("client used reserved bits")
    if not second & 0x80:
        raise AssertionError("client frame was not masked")
    length = second & 0x7F
    if length == 126:
        length = struct.unpack("!H", peer.read_exact(2, deadline))[0]
    elif length == 127:
        length = struct.unpack("!Q", peer.read_exact(8, deadline))[0]
    mask = peer.read_exact(4, deadline)
    payload = peer.read_exact(length, deadline) if length else b""
    payload = bytes(byte ^ mask[index & 3] for index, byte in enumerate(payload))
    return fin, opcode, payload


class MockWebSocketServer:
    """A clean in-process RFC 6455 server: completes the handshake, then scripts."""

    def __init__(self, handler):
        self.handler = handler
        self.requests = []
        self.errors = []
        self.connection_count = 0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._threads = []
        self._peers = []
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(16)
        self._listener.settimeout(0.1)
        self.port = self._listener.getsockname()[1]
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="mock-ws-accept", daemon=True)

    @property
    def url(self):
        return f"ws://127.0.0.1:{self.port}"

    def __enter__(self):
        self._accept_thread.start()
        return self

    def __exit__(self, *exc):
        self.shutdown()
        return False

    def shutdown(self):
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        self._accept_thread.join(timeout=2.0)
        with self._lock:
            peers = list(self._peers)
            threads = list(self._threads)
        for peer in peers:
            peer.abort()
        for thread in threads:
            thread.join(timeout=2.0)

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with self._lock:
                index = self.connection_count
                self.connection_count += 1
                thread = threading.Thread(
                    target=self._serve, args=(conn, index),
                    name=f"mock-ws-{index}", daemon=True)
                self._threads.append(thread)
            thread.start()

    def _serve(self, conn, index):
        peer = None
        try:
            conn.settimeout(5.0)
            collected = bytearray()
            while b"\r\n\r\n" not in collected:
                chunk = conn.recv(4096)
                if not chunk:
                    raise EOFError("handshake EOF")
                collected.extend(chunk)
            head, _, remainder = bytes(collected).partition(b"\r\n\r\n")
            lines = head.decode("iso-8859-1").split("\r\n")
            method, path, _ = lines[0].split(" ", 2)
            headers = {}
            for line in lines[1:]:
                name, separator, value = line.partition(":")
                if separator:
                    headers[name.strip().lower()] = value.strip()
            request = {"method": method, "path": path, "headers": headers}
            key = headers.get("sec-websocket-key", "")
            accept = base64.b64encode(
                hashlib.sha1((key + WS_GUID).encode("ascii")).digest()).decode("ascii")
            response = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            )
            conn.sendall(response.encode("ascii"))
            peer = ServerPeer(conn, remainder, request)
            with self._lock:
                self.requests.append(request)
                self._peers.append(peer)
            self.handler(peer, index)
        except (OSError, EOFError, TimeoutError):
            pass
        except Exception as error:  # surfaced by tests that care about handler failures
            with self._lock:
                self.errors.append(error)
        finally:
            if peer is not None:
                peer.abort()
            else:
                try:
                    conn.close()
                except OSError:
                    pass


class RawHTTPServer:
    """Accepts one request and returns a fixed non-upgrade HTTP response."""

    def __init__(self, response):
        self.response = response
        self.requests = []
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(1)
        self._listener.settimeout(5.0)
        self.port = self._listener.getsockname()[1]
        self._thread = threading.Thread(
            target=self._run, name="mock-http-one", daemon=True)

    @property
    def url(self):
        return f"ws://127.0.0.1:{self.port}/v1/ws"

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._thread.join(timeout=2.0)
        try:
            self._listener.close()
        except OSError:
            pass
        return False

    def _run(self):
        try:
            conn, _ = self._listener.accept()
            conn.settimeout(2.0)
            collected = bytearray()
            while b"\r\n\r\n" not in collected:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                collected.extend(chunk)
            self.requests.append(bytes(collected))
            conn.sendall(self.response)
            conn.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except (OSError, UnboundLocalError):
                pass


def auth_handler(hints=(), close_code=None, close_reason="", auths=None,
                 ready=True, after_ready=None):
    """Build a handler that authenticates, optionally hints, then holds the socket."""
    def handler(peer, index):
        auth = json.loads(peer.recv_text())
        if auths is not None:
            auths.append(auth)
        if ready:
            peer.send_text('{"type":"ready"}')
        if after_ready is not None:
            after_ready(peer, index)
        for frame in hints:
            peer.send_text(frame)
        if close_code is not None:
            peer.close(close_code, close_reason)
            return
        try:
            peer.recv_frame(timeout=10.0)
        except (TimeoutError, OSError, EOFError):
            pass
    return handler


def make_message(seq, message_id=None, text=None, created_at=None):
    return {
        "id": message_id or f"msg-{seq}",
        "conversation_id": CONVERSATION,
        "sender": "agent:echo",
        "seq": seq,
        "client_key": f"key-{seq}",
        "text": text or f"message {seq}",
        "created_at": created_at or "2026-12-04T12:00:00.123456Z",
    }


def make_tombstone(seq, created_at=None):
    return {
        "id": f"msg-{seq}",
        "seq": seq,
        "sender": "agent:echo",
        "created_at": created_at or "2026-12-04T12:00:00.123456Z",
        "redacted_at": "2026-12-04T12:00:05.000000Z",
    }


def make_hint(seq, event_id=None, conversation_id=CONVERSATION,
              event_type="message.created.v1"):
    variant = "9000" if event_type == "message.redacted.v1" else "8000"
    return {
        "schema_version": 1,
        "event_id": event_id or f"00000000-0000-4000-{variant}-{seq:012x}",
        "event_type": event_type,
        "app": "demo",
        "conversation_id": conversation_id,
        "seq": seq,
        "created_at": "2026-12-04T12:00:00.123456Z",
    }


def hint_frame(seq, event_id=None, conversation_id=CONVERSATION,
               event_type="message.created.v1"):
    hint = make_hint(seq, event_id, conversation_id, event_type)
    return json.dumps({"type": "hint", "hint": hint})


def recall_hint(seq, event_id=None):
    return make_hint(seq, event_id, event_type="message.redacted.v1")


def hold_until_closed(peer):
    try:
        peer.recv_frame(timeout=10.0)
    except (TimeoutError, OSError, EOFError):
        pass


class FakeHistory:
    """Deterministic stand-in for Client.history with exact call recording."""

    def __init__(self, pages=(), wait_for=None, token="token"):
        self.pages = [list(page) for page in pages]
        self.calls = []
        self.wait_for = wait_for
        self.token = lambda: token

    def history(self, conversation_id, after=0, limit=50):
        self.calls.append((conversation_id, after, limit))
        if self.wait_for is not None:
            self.wait_for()
        return self.pages.pop(0) if self.pages else []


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


class SendTest(ClientTest):
    def test_optional_fields_are_sent_only_when_not_none(self):
        client = self.make_client()
        client.http.respond(200, b'{"seq": 1}')
        self.assertEqual(client.send("a/b c", "k1", "hi"), {"seq": 1})
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url,
                         "http://example.test/v1/conversations/a%2Fb%20c/messages")
        self.assertEqual(self.body_of(client), {"client_key": "k1", "text": "hi"})

        client.http.respond(200, b'{"seq": 2}')
        client.send("room-1", "k2", "hi", reply_to_seq=None, mentions=None, metadata=None)
        self.assertEqual(self.body_of(client), {"client_key": "k2", "text": "hi"})

        mentions = [{"kind": "human", "sub": "a"}]
        metadata = {"thread": {"n": 1}}
        client.http.respond(200, b'{"seq": 3}')
        client.send("room-1", "k3", "hi", reply_to_seq=2, mentions=mentions,
                    metadata=metadata)
        self.assertEqual(self.body_of(client), {
            "client_key": "k3", "text": "hi", "reply_to_seq": 2,
            "mentions": mentions, "metadata": metadata,
        })

    def test_empty_and_invalid_values_travel_unchanged(self):
        client = self.make_client()
        client.http.respond(200, b'{"seq": 1}')
        client.send("room-1", "", "", reply_to_seq=0, mentions=[], metadata={})
        self.assertEqual(self.body_of(client), {
            "client_key": "", "text": "", "reply_to_seq": 0,
            "mentions": [], "metadata": {},
        })


class HistoryPageTest(ClientTest):
    BASE = "http://example.test/v1/conversations/room-1/messages"
    PAGE = {"messages": [{"seq": 7}], "last_seq": 9}

    def page(self, **kwargs):
        client = self.make_client()
        client.http.respond(200, json.dumps(self.PAGE).encode("utf-8"))
        self.assertEqual(client.history_page("room-1", **kwargs), self.PAGE)
        self.assertEqual(self.last(client).get_method(), "GET")
        self.assertIsNone(self.last(client).data)
        return self.last(client).full_url

    def test_tail_page_sends_only_limit(self):
        self.assertEqual(self.page(), self.BASE + "?limit=50")
        self.assertEqual(self.page(limit=5), self.BASE + "?limit=5")

    def test_before_and_after_including_zero(self):
        self.assertEqual(self.page(before=8, limit=2), self.BASE + "?limit=2&before=8")
        self.assertEqual(self.page(after=0), self.BASE + "?limit=50&after=0")
        # Mutually exclusive on the server, which owns the rejection.
        self.assertEqual(self.page(after=1, before=8),
                         self.BASE + "?limit=50&after=1&before=8")

    def test_history_keeps_returning_the_forward_message_list(self):
        client = self.make_client()
        client.http.respond(200, json.dumps(self.PAGE).encode("utf-8"))
        self.assertEqual(client.history("room-1"), self.PAGE["messages"])
        self.assertEqual(self.last(client).full_url, self.BASE + "?limit=50&after=0")
        client.http.respond(200, b'{"messages": [], "last_seq": 4}')
        self.assertEqual(client.history("room-1", 4, 3), [])
        self.assertEqual(self.last(client).full_url, self.BASE + "?limit=3&after=4")


class ListConversationsTest(ClientTest):
    def test_default_cursor_and_kind(self):
        client = self.make_client()
        payload = {"conversations": [], "next_cursor": "n"}
        client.http.respond(200, json.dumps(payload).encode("utf-8"))
        self.assertEqual(client.list_conversations(), payload)
        self.assertEqual(self.last(client).get_method(), "GET")
        self.assertEqual(self.last(client).full_url,
                         "http://example.test/v1/conversations?limit=50")
        self.assertIsNone(self.last(client).data)

        client.http.respond(200, b'{"conversations": []}')
        client.list_conversations(limit=2, cursor="a+b/c=", kind="direct")
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/conversations?limit=2&cursor=a%2Bb%2Fc%3D&kind=direct")


class DeleteGroupTest(ClientTest):
    def test_empty_body_204(self):
        client = self.make_client()
        client.http.respond(204, None)
        self.assertIsNone(client.delete_group("a/b c"))
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url,
                         "http://example.test/v1/conversations/a%2Fb%20c/delete")
        self.assertIsNone(req.data)

    def test_uncertain_delete_is_never_retried(self):
        client = self.make_client()
        client.http.network("connection reset")
        with self.assertRaises(URLError):
            client.delete_group("room-1")
        self.assertEqual(len(client.http.calls), 1)


class MembersTest(ClientTest):
    def test_list_members_pages(self):
        client = self.make_client()
        payload = {"members": [], "next_cursor": "n"}
        client.http.respond(200, json.dumps(payload).encode("utf-8"))
        self.assertEqual(client.list_members("room-1"), payload)
        self.assertEqual(self.last(client).get_method(), "GET")
        self.assertEqual(self.last(client).full_url,
                         "http://example.test/v1/conversations/room-1/members?limit=50")
        client.http.respond(200, b'{"members": []}')
        client.list_members("a/b c", limit=2, cursor="x+y=")
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/conversations/a%2Fb%20c/members?limit=2&cursor=x%2By%3D")

    def test_add_member_role_is_optional(self):
        client = self.make_client()
        client.http.respond(204, None)
        self.assertIsNone(client.add_member("room-1", kind="human", sub=".."))
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url,
                         "http://example.test/v1/conversations/room-1/members/add")
        self.assertEqual(self.body_of(client), {"kind": "human", "sub": ".."})
        client.http.respond(204, None)
        client.add_member("room-1", kind="agent", sub="a", role="manager")
        self.assertEqual(self.body_of(client),
                         {"kind": "agent", "sub": "a", "role": "manager"})


class MarkReadTest(ClientTest):
    def test_posts_seq_and_returns_read_state(self):
        client = self.make_client()
        state = {"read_seq": 0, "last_seq": 3, "unread_count": 3}
        client.http.respond(200, json.dumps(state).encode("utf-8"))
        self.assertEqual(client.mark_read("room-1", 0), state)
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, "http://example.test/v1/conversations/room-1/read")
        self.assertEqual(self.body_of(client), {"seq": 0})


class RedactMessageTest(ClientTest):
    def test_empty_body_returns_tombstone(self):
        client = self.make_client()
        tombstone = make_tombstone(7)
        client.http.respond(200, json.dumps(tombstone).encode("utf-8"))
        self.assertEqual(client.redact_message("a/b c", 7), tombstone)
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(
            req.full_url,
            "http://example.test/v1/conversations/a%2Fb%20c/messages/7/redact")
        self.assertIsNone(req.data)

    def test_seq_is_quoted_and_failures_are_not_retried(self):
        client = self.make_client()
        client.http.error(409, b'{"error":"recall_window_expired"}')
        with self.assertRaises(MessagingError) as raised:
            client.redact_message("room-1", "1/../2")
        self.assertEqual(raised.exception.code, "recall_window_expired")
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/conversations/room-1/messages/1%2F..%2F2/redact")
        client.http.network("connection reset")
        with self.assertRaises(URLError):
            client.redact_message("room-1", 1)
        self.assertEqual(len(client.http.calls), 2)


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


class WebSocketConnectionTest(unittest.TestCase):
    def test_connect_sends_valid_handshake_and_masks_frames(self):
        received = threading.Event()
        observed = {}

        def handler(peer, index):
            observed["path"] = peer.request["path"]
            observed["headers"] = peer.request["headers"]
            peer.send_text("hello")
            _, opcode, payload = peer.recv_frame(timeout=2)
            observed["client"] = (opcode, payload)
            received.set()
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(
                server.url + "/v1/ws", origin="http://example.test",
                headers={"X-Test": "yes"}, timeout=2.0)
            try:
                self.assertEqual(connection.recv_text(timeout=2), "hello")
                connection.send_text("world")
                self.assertTrue(received.wait(2), "server did not receive the client frame")
            finally:
                connection.close()

        key = server.requests[0]["headers"]["sec-websocket-key"]
        self.assertEqual(observed["path"], "/v1/ws")
        self.assertEqual(observed["headers"]["upgrade"], "websocket")
        self.assertEqual(observed["headers"]["connection"], "Upgrade")
        self.assertEqual(observed["headers"]["sec-websocket-version"], "13")
        self.assertEqual(observed["headers"]["origin"], "http://example.test")
        self.assertEqual(observed["headers"]["x-test"], "yes")
        self.assertEqual(len(base64.b64decode(key)), 16)
        self.assertEqual(observed["client"], (0x1, b"world"))

    def test_non_101_upgrade_raises_status_headers_body(self):
        payload = b'{"error":"not_found"}'
        response = (
            b"HTTP/1.1 404 Not Found\r\n"
            b"Content-Type: application/json\r\n"
            b"Cache-Control: no-store\r\n"
            b"Content-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload
        )
        with RawHTTPServer(response) as server:
            with self.assertRaises(WebSocketError) as raised:
                WebSocketConnection.connect(server.url, timeout=2.0)
        error = raised.exception
        self.assertEqual(error.status, 404)
        self.assertEqual(error.headers["content-type"], "application/json")
        self.assertEqual(error.headers["cache-control"], "no-store")
        self.assertEqual(error.body, payload)

    def test_text_binary_fragmented_and_interleaved_ping(self):
        def handler(peer, index):
            peer.send_text("hello")
            peer.send_frame(0x2, b"\x00\x01")
            peer.send_frame(0x1, b"frag-", fin=False)
            peer.send_frame(0x9, b"ping")
            peer.send_frame(0x0, b"ment", fin=True)
            peer.send_text("done")
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(server.url, timeout=2.0)
            try:
                self.assertEqual(connection.recv_text(timeout=2), "hello")
                binary = connection.recv_frame(timeout=2)
                self.assertEqual((binary.opcode, binary.payload), (0x2, b"\x00\x01"))
                fragmented = connection.recv_frame(timeout=2)
                self.assertEqual((fragmented.opcode, fragmented.payload),
                                 (0x1, b"frag-ment"))
                self.assertEqual(connection.recv_text(timeout=2), "done")
            finally:
                connection.close()

    def test_16_and_64_bit_frame_lengths(self):
        medium = b"m" * 130
        large = b"l" * 70000

        def handler(peer, index):
            peer.send_frame(0x2, medium)
            peer.send_frame(0x2, large)
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(server.url, timeout=2.0)
            try:
                self.assertEqual(connection.recv_frame(timeout=2).payload, medium)
                self.assertEqual(connection.recv_frame(timeout=2).payload, large)
            finally:
                connection.close()

    def test_automatic_ping_pong(self):
        saw_pong = threading.Event()

        def handler(peer, index):
            peer.send_frame(0x9, b"nonce")
            _, opcode, payload = peer.recv_frame(timeout=2)
            self.assertEqual((opcode, payload), (0xA, b"nonce"))
            peer.send_text("after-pong")
            saw_pong.set()
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(server.url, timeout=2.0)
            try:
                self.assertEqual(connection.recv_text(timeout=2), "after-pong")
                self.assertTrue(saw_pong.wait(2))
            finally:
                connection.close()
        self.assertEqual(server.errors, [])

    def test_auto_pong_can_be_disabled_and_sent_manually(self):
        observed = []
        done = threading.Event()

        def handler(peer, index):
            peer.send_frame(0x9, b"unanswered")
            try:
                observed.append(peer.recv_frame(timeout=0.2))
            except TimeoutError:
                observed.append(None)
            peer.send_text("after")
            observed.append(peer.recv_frame(timeout=2))
            done.set()
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(
                server.url, timeout=2.0, auto_pong=False)
            try:
                self.assertEqual(connection.recv_text(timeout=2), "after")
                connection.send_pong(b"manual")
                self.assertTrue(done.wait(2))
            finally:
                connection.close()
        self.assertIsNone(observed[0])
        self.assertEqual(observed[1][1:], (0xA, b"manual"))

    def test_close_frame_decodes_code_and_reason(self):
        reply = {}

        def handler(peer, index):
            peer.close(WS_CLOSE_AUTH_FAILED, "authentication failed")
            reply["frame"] = peer.recv_frame(timeout=2)
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(server.url, timeout=2.0)
            with self.assertRaises(WebSocketClosed) as raised:
                connection.recv_text(timeout=2)
        self.assertEqual((raised.exception.code, raised.exception.reason),
                         (WS_CLOSE_AUTH_FAILED, "authentication failed"))
        _, opcode, payload = reply["frame"]
        self.assertEqual(opcode, 0x8)
        self.assertEqual(struct.unpack("!H", payload[:2])[0], WS_CLOSE_AUTH_FAILED)

    def test_masked_server_frame_is_rejected(self):
        def handler(peer, index):
            peer.send_frame(0x1, b"masked", masked=True)
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(server.url, timeout=2.0)
            with self.assertRaises(WebSocketError):
                connection.recv_text(timeout=2)
            connection.close()

    def test_context_manager_closes_connection(self):
        def handler(peer, index):
            peer.send_text("inside")
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            with WebSocketConnection.connect(server.url, timeout=2.0) as connection:
                self.assertEqual(connection.recv_text(timeout=2), "inside")
            self.assertTrue(connection._closed)

    def test_bare_query_is_preserved_for_server_rejection(self):
        def handler(peer, index):
            peer.send_text("ok")
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            connection = WebSocketConnection.connect(server.url + "/v1/ws?", timeout=2.0)
            try:
                self.assertEqual(connection.recv_text(timeout=2), "ok")
            finally:
                connection.close()
        self.assertEqual(server.requests[0]["path"], "/v1/ws?")


class LiveSubscriptionTest(unittest.TestCase):
    def test_exact_auth_frame_ready_and_hint(self):
        auths = []
        hint = make_hint(1)
        with MockWebSocketServer(auth_handler(hints=[hint_frame(1)], auths=auths)) as server:
            subscription = LiveSubscription.open(
                server.url + "/v1/ws", "compact-jws", CONVERSATION, timeout=2.0)
            try:
                received = subscription.recv_hint(timeout=2)
            finally:
                subscription.close()
        self.assertEqual(list(auths[0]), ["type", "credential", "conversation_id"])
        self.assertEqual(auths[0], {"type": "auth", "credential": "compact-jws",
                                    "conversation_id": CONVERSATION})
        self.assertEqual(received, hint)

    def test_close_codes_propagate_before_ready(self):
        for code in (WS_CLOSE_AUTH_FAILED, WS_CLOSE_NOT_AUTHORIZED,
                     WS_CLOSE_ADMISSION_INVALID, WS_CLOSE_SLOW_CONSUMER,
                     WS_CLOSE_CONNECTION_LIMIT, WS_CLOSE_UNAVAILABLE,
                     WS_CLOSE_SERVICE_RESTART):
            with self.subTest(code=code):
                server = MockWebSocketServer(auth_handler(
                    ready=False, close_code=code, close_reason="reason"))
                with server:
                    with self.assertRaises(WebSocketClosed) as raised:
                        LiveSubscription.open(
                            server.url + "/v1/ws", "credential", CONVERSATION,
                            timeout=2.0)
                self.assertEqual(raised.exception.code, code)
                self.assertEqual(raised.exception.reason, "reason")
                self.assertEqual(server.connection_count, 1)

    def test_invalid_hint_shape_is_rejected(self):
        def handler(peer, index):
            peer.recv_text()
            peer.send_text('{"type":"ready"}')
            peer.send_text('{"type":"hint","hint":{"seq":1}}')
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            subscription = LiveSubscription.open(
                server.url, "credential", CONVERSATION, timeout=2.0)
            try:
                with self.assertRaises(WebSocketError):
                    subscription.recv_hint(timeout=2)
            finally:
                subscription.close()

    def test_ready_frame_is_required(self):
        def handler(peer, index):
            peer.recv_text()
            peer.send_text('{"type":"pong"}')
            hold_until_closed(peer)

        with MockWebSocketServer(handler) as server:
            with self.assertRaises(WebSocketError):
                LiveSubscription.open(server.url, "credential", CONVERSATION,
                                      timeout=2.0)


    def test_redacted_hint_accepted_and_unknown_event_types_rejected(self):
        frame = hint_frame(1, event_type="message.redacted.v1")
        with MockWebSocketServer(auth_handler(hints=[frame])) as server:
            subscription = LiveSubscription.open(
                server.url, "credential", CONVERSATION, timeout=2.0)
            try:
                self.assertEqual(subscription.recv_hint(timeout=2), recall_hint(1))
            finally:
                subscription.close()

        for event_type in ("message.deleted.v1", "message.redacted.v2",
                           ["message.created.v1"], None):
            with self.subTest(event_type=event_type):
                hint = dict(make_hint(1), event_type=event_type)
                bad = json.dumps({"type": "hint", "hint": hint})
                with MockWebSocketServer(auth_handler(hints=[bad])) as server:
                    subscription = LiveSubscription.open(
                        server.url, "credential", CONVERSATION, timeout=2.0)
                    try:
                        with self.assertRaisesRegex(WebSocketError, "event_type"):
                            subscription.recv_hint(timeout=2)
                    finally:
                        subscription.close()


class RoomSyncerTest(unittest.TestCase):
    def test_initial_catch_up_stops_without_extra_get(self):
        first, second = make_message(1), make_message(2)
        history = FakeHistory([[first, second]])
        with MockWebSocketServer(auth_handler()) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION)
            try:
                syncer.start()
                self.assertEqual(syncer.cursor, 2)
                self.assertEqual(syncer.messages, [first, second])
                self.assertEqual(history.calls, [(CONVERSATION, 0, 50)])
            finally:
                syncer.close()

    def test_live_hint_triggers_catch_up_with_one_fetch(self):
        first, second = make_message(1), make_message(2)
        history = FakeHistory([[first], [second]])
        delivered = []
        with MockWebSocketServer(auth_handler(hints=[hint_frame(2)])) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                on_message=delivered.append)
            try:
                syncer.start()
                syncer.wait_for_seq(2, timeout=5.0)
                self.assertEqual(syncer.cursor, 2)
                self.assertEqual(syncer.messages[-1], second)
                self.assertEqual([message["seq"] for message in delivered], [1, 2])
                self.assertEqual(history.calls, [(CONVERSATION, 0, 50),
                                                 (CONVERSATION, 1, 50)])
            finally:
                syncer.close()

    def test_off_by_one_empty_page_then_hint_fetches_again(self):
        message = make_message(11)
        syncer = None

        def wait_for_hint():
            deadline = time.monotonic() + 3.0
            while syncer.max_hint_seq < 11:
                if time.monotonic() >= deadline:
                    raise AssertionError("hint was not buffered")
                time.sleep(0.001)

        history = FakeHistory([[], [message]], wait_for=wait_for_hint)
        with MockWebSocketServer(auth_handler(hints=[hint_frame(11)])) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                cursor=10)
            try:
                syncer.start()
                self.assertEqual(syncer.cursor, 11)
                self.assertEqual(syncer.messages, [message])
                self.assertEqual(history.calls, [(CONVERSATION, 10, 50),
                                                 (CONVERSATION, 10, 50)])
            finally:
                syncer.close()

    def test_duplicate_event_ids_are_deduplicated(self):
        message = make_message(2)
        history = FakeHistory([[message]])
        delivered = []
        dup_id = "11111111-1111-4111-8111-111111111111"
        hints = [hint_frame(2, dup_id), hint_frame(2, dup_id)]
        with MockWebSocketServer(auth_handler(hints=hints)) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                cursor=1, on_message=delivered.append)
            try:
                syncer.start()
                syncer.wait_for_seq(2, timeout=5.0)
                deadline = time.monotonic() + 2.0
                while not syncer.seen_event_ids and time.monotonic() < deadline:
                    time.sleep(0.001)
                self.assertEqual(syncer.cursor, 2)
                self.assertEqual(syncer.messages, [message])
                self.assertEqual(len(delivered), 1)
                self.assertEqual(syncer.seen_event_ids, {dup_id})
                self.assertEqual(len(history.calls), 1)
            finally:
                syncer.close()

    def test_out_of_order_hints_apply_contiguously(self):
        messages = [make_message(1), make_message(2), make_message(3)]
        history = FakeHistory([messages])
        delivered = []
        hints = [hint_frame(3), hint_frame(2)]
        with MockWebSocketServer(auth_handler(hints=hints)) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                on_message=lambda message: delivered.append(message["seq"]))
            try:
                syncer.start()
                syncer.wait_for_seq(3, timeout=5.0)
                self.assertEqual([message["seq"] for message in syncer.messages], [1, 2, 3])
                self.assertEqual(delivered, [1, 2, 3])
                self.assertEqual(len(history.calls), 1)
            finally:
                syncer.close()

    def test_history_gap_raises_sync_gap_error(self):
        first, third = make_message(1), make_message(3)
        history = FakeHistory([[first, third]])
        with MockWebSocketServer(auth_handler()) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION)
            try:
                with self.assertRaises(SyncGapError):
                    syncer.start()
                self.assertEqual(syncer.cursor, 1)
                self.assertEqual(syncer.messages, [first])
            finally:
                syncer.close()

    def test_empty_history_below_hint_exhausts_retries(self):
        syncer = None

        def wait_for_hint():
            deadline = time.monotonic() + 3.0
            while syncer.max_hint_seq < 1:
                if time.monotonic() >= deadline:
                    raise AssertionError("hint was not buffered")
                time.sleep(0.001)

        history = FakeHistory([[], [], []], wait_for=wait_for_hint)
        with MockWebSocketServer(auth_handler(hints=[hint_frame(1)])) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                max_empty_retries=2)
            try:
                with self.assertRaises(SyncGapError):
                    syncer.start()
                self.assertEqual(len(history.calls), 3)
            finally:
                syncer.close()

    def test_history_stall_below_hint_high_water_raises(self):
        syncer = None

        def wait_for_hint():
            deadline = time.monotonic() + 3.0
            while syncer.max_hint_seq < 11:
                if time.monotonic() >= deadline:
                    raise AssertionError("hint was not buffered")
                time.sleep(0.001)

        stale = make_message(5)
        history = FakeHistory([[stale], [stale], [stale]], wait_for=wait_for_hint)
        with MockWebSocketServer(auth_handler(hints=[hint_frame(11)])) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                cursor=10, max_empty_retries=2)
            try:
                with self.assertRaises(SyncGapError):
                    syncer.start()
                self.assertEqual(len(history.calls), 3)
                self.assertEqual(syncer.cursor, 10)
            finally:
                syncer.close()

    def test_sender_hint_before_ack_is_not_duplicated(self):
        message = make_message(1)
        history = FakeHistory([[message]])
        delivered = []
        with MockWebSocketServer(auth_handler(hints=[hint_frame(1)])) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                on_message=delivered.append)
            try:
                syncer.start()
                syncer.wait_for_seq(1, timeout=5.0)
                applied = syncer.record_sent_message(message)
                self.assertFalse(applied)
                self.assertEqual(syncer.cursor, 1)
                self.assertEqual(syncer.messages, [message])
                self.assertEqual(len(delivered), 1)
            finally:
                syncer.close()

    def test_sender_ack_buffers_until_the_missing_seq_is_fetched(self):
        second, sent = make_message(2), make_message(3)
        history = FakeHistory([[], [second]])
        delivered = []
        with MockWebSocketServer(auth_handler()) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                cursor=1, on_message=delivered.append)
            try:
                syncer.start()
                applied = syncer.record_sent_message(sent)
                self.assertTrue(applied)
                self.assertEqual(syncer.cursor, 3)
                self.assertEqual(syncer.messages, [second, sent])
                self.assertEqual([message["seq"] for message in delivered], [2, 3])
                self.assertEqual(history.calls, [(CONVERSATION, 1, 50),
                                                 (CONVERSATION, 1, 50)])
            finally:
                syncer.close()

    def test_reconnect_with_fresh_token_for_retryable_codes(self):
        for code in (WS_CLOSE_SERVICE_RESTART, WS_CLOSE_SLOW_CONSUMER,
                     WS_CLOSE_CONNECTION_LIMIT, WS_CLOSE_UNAVAILABLE):
            with self.subTest(code=code):
                auths = []
                message = make_message(1)

                def handler(peer, index, code=code):
                    auths.append(json.loads(peer.recv_text())["credential"])
                    peer.send_text('{"type":"ready"}')
                    if index == 0:
                        peer.close(code, "retry")
                        return
                    peer.send_text(hint_frame(1))
                    hold_until_closed(peer)

                history = FakeHistory([[], [message]])
                tokens = iter(["token-a", "token-b"])
                server = MockWebSocketServer(handler)
                with server:
                    syncer = RoomSyncer(
                        history, server.url + "/v1/ws", CONVERSATION,
                        token_provider=lambda: next(tokens),
                        backoff_base=0.001, backoff_max=0.004)
                    try:
                        syncer.start()
                        syncer.wait_for_seq(1, timeout=5.0)
                        self.assertEqual(syncer.cursor, 1)
                    finally:
                        syncer.close()
                self.assertEqual(auths, ["token-a", "token-b"])
                self.assertEqual(server.connection_count, 2)

    def test_wait_for_seq_retries_an_initial_restart_close(self):
        auths = []
        message = make_message(1)

        def handler(peer, index):
            auths.append(json.loads(peer.recv_text())["credential"])
            if index == 0:
                peer.close(WS_CLOSE_SERVICE_RESTART, "service restart")
                return
            peer.send_text('{"type":"ready"}')
            peer.send_text(hint_frame(1))
            hold_until_closed(peer)

        history = FakeHistory([[message]])
        tokens = iter(["token-a", "token-b"])
        with MockWebSocketServer(handler) as server:
            syncer = RoomSyncer(
                history, server.url + "/v1/ws", CONVERSATION,
                token_provider=lambda: next(tokens),
                backoff_base=0.001, backoff_max=0.004)
            try:
                syncer.wait_for_seq(1, timeout=5.0)
                self.assertEqual(syncer.cursor, 1)
            finally:
                syncer.close()
        self.assertEqual(auths, ["token-a", "token-b"])

    def test_transport_loss_reconnects(self):
        auths = []
        message = make_message(1)

        def handler(peer, index):
            auths.append(json.loads(peer.recv_text())["credential"])
            peer.send_text('{"type":"ready"}')
            if index == 0:
                peer.abort()
                return
            peer.send_text(hint_frame(1))
            hold_until_closed(peer)

        history = FakeHistory([[], [message]])
        tokens = iter(["token-a", "token-b"])
        with MockWebSocketServer(handler) as server:
            syncer = RoomSyncer(
                history, server.url + "/v1/ws", CONVERSATION,
                token_provider=lambda: next(tokens),
                backoff_base=0.001, backoff_max=0.004)
            try:
                syncer.start()
                syncer.wait_for_seq(1, timeout=5.0)
                self.assertEqual(syncer.cursor, 1)
            finally:
                syncer.close()
        self.assertEqual(auths, ["token-a", "token-b"])

    def test_reconnect_after_auth_failure_renews_the_token(self):
        auths = []
        message = make_message(1)

        def handler(peer, index):
            auths.append(json.loads(peer.recv_text())["credential"])
            peer.send_text('{"type":"ready"}')
            if index == 0:
                peer.close(WS_CLOSE_AUTH_FAILED, "authentication failed")
                return
            peer.send_text(hint_frame(1))
            hold_until_closed(peer)

        history = FakeHistory([[], [message]])
        tokens = iter(["expired", "fresh"])
        with MockWebSocketServer(handler) as server:
            syncer = RoomSyncer(
                history, server.url + "/v1/ws", CONVERSATION,
                token_provider=lambda: next(tokens),
                backoff_base=0.001, backoff_max=0.004)
            try:
                syncer.start()
                syncer.wait_for_seq(1, timeout=5.0)
                self.assertEqual(syncer.cursor, 1)
            finally:
                syncer.close()
        self.assertEqual(auths, ["expired", "fresh"])

    def test_reconnect_uses_equal_jitter(self):
        auths = []
        message = make_message(1)

        def handler(peer, index):
            auths.append(json.loads(peer.recv_text())["credential"])
            peer.send_text('{"type":"ready"}')
            if index == 0:
                peer.close(WS_CLOSE_SERVICE_RESTART, "service restart")
                return
            peer.send_text(hint_frame(1))
            hold_until_closed(peer)

        history = FakeHistory([[], [message]])
        tokens = iter(["a", "b"])
        with MockWebSocketServer(handler) as server:
            syncer = RoomSyncer(
                history, server.url + "/v1/ws", CONVERSATION,
                token_provider=lambda: next(tokens),
                backoff_base=0.1, backoff_max=2.0)
            try:
                syncer.start()
                with mock.patch("messaging.random.uniform", return_value=0.0) as uniform:
                    syncer.wait_for_seq(1, timeout=5.0)
            finally:
                syncer.close()
        uniform.assert_called_once_with(0.05, 0.1)

    def test_auth_failure_with_unchanged_token_stops(self):
        def handler(peer, index):
            peer.recv_text()
            peer.send_text('{"type":"ready"}')
            peer.close(WS_CLOSE_AUTH_FAILED, "authentication failed")

        history = FakeHistory([[]])
        with MockWebSocketServer(handler) as server:
            syncer = RoomSyncer(
                history, server.url + "/v1/ws", CONVERSATION,
                token_provider=lambda: "stale",
                backoff_base=0.001, backoff_max=0.004)
            try:
                syncer.start()
                with self.assertRaises(WebSocketClosed) as raised:
                    syncer.wait_for_seq(1, timeout=5.0)
                self.assertEqual(raised.exception.code, WS_CLOSE_AUTH_FAILED)
            finally:
                syncer.close()
        self.assertEqual(server.connection_count, 1)

    def test_not_authorized_and_admission_invalid_are_terminal(self):
        for code in (WS_CLOSE_NOT_AUTHORIZED, WS_CLOSE_ADMISSION_INVALID):
            with self.subTest(code=code):
                def handler(peer, index, code=code):
                    peer.recv_text()
                    peer.send_text('{"type":"ready"}')
                    peer.close(code, "terminal")

                history = FakeHistory([[]])
                server = MockWebSocketServer(handler)
                with server:
                    syncer = RoomSyncer(
                        history, server.url + "/v1/ws", CONVERSATION,
                        backoff_base=0.001, backoff_max=0.004)
                    try:
                        syncer.start()
                        with self.assertRaises(WebSocketClosed) as raised:
                            syncer.wait_for_seq(1, timeout=5.0)
                        self.assertEqual(raised.exception.code, code)
                    finally:
                        syncer.close()
                self.assertEqual(server.connection_count, 1)

    def test_close_interrupts_a_waiting_consumer(self):
        with MockWebSocketServer(auth_handler()) as server:
            syncer = RoomSyncer(FakeHistory([[]]), server.url + "/v1/ws",
                                CONVERSATION)
            syncer.start()
            errors = []

            def wait():
                try:
                    syncer.wait_for_seq(2, timeout=5.0)
                except BaseException as error:
                    errors.append(error)

            waiter = threading.Thread(target=wait, name="syncer-waiter", daemon=True)
            waiter.start()
            time.sleep(0.05)
            syncer.close()
            waiter.join(timeout=2.0)
            self.assertFalse(waiter.is_alive())
            self.assertTrue(any(isinstance(error, WebSocketError)
                                for error in errors))

    def test_close_joins_the_reader_thread(self):
        with MockWebSocketServer(auth_handler()) as server:
            syncer = RoomSyncer(FakeHistory([[]]), server.url + "/v1/ws",
                                CONVERSATION)
            syncer.start()
            reader = syncer._reader_thread
            self.assertTrue(reader.is_alive())
            syncer.close()
            self.assertFalse(reader.is_alive())
        self.assertEqual(
            [thread for thread in threading.enumerate()
             if thread.name == "room-syncer-reader"], [])

    def test_real_http_history_server(self):
        release = threading.Event()
        message = make_message(1)

        def handler(peer, index):
            peer.recv_text()
            peer.send_text('{"type":"ready"}')
            release.wait(5.0)
            peer.send_text(hint_frame(1))
            hold_until_closed(peer)

        with HistoryHTTPServer() as history, MockWebSocketServer(handler) as server:
            client = Client(history.base, lambda: "token")
            syncer = RoomSyncer(client, server.url + "/v1/ws", CONVERSATION)
            try:
                syncer.start()
                with history.lock:
                    history.messages.append(message)
                release.set()
                syncer.wait_for_seq(1, timeout=5.0)
                self.assertEqual(syncer.cursor, 1)
                self.assertEqual(syncer.messages[-1], message)
                self.assertTrue(any(after == 0 for _, after, _ in history.requests))
            finally:
                syncer.close()
        self.assertEqual(syncer.cursor, 1)

    def test_callback_failure_preserves_cursor_and_buffered_sender_ack(self):
        first, second = make_message(1), make_message(2)
        history = FakeHistory([[], [first], [first, second]])
        delivered = []
        fail_once = {"flag": True}

        def on_msg(msg):
            if msg["seq"] == 1 and fail_once["flag"]:
                fail_once["flag"] = False
                raise RuntimeError("transient render error")
            delivered.append(msg["seq"])

        with MockWebSocketServer(auth_handler()) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                on_message=on_msg)
            try:
                syncer.start()
                with self.assertRaises(RuntimeError):
                    syncer.record_sent_message(second)
                self.assertEqual(syncer.cursor, 0)
                self.assertEqual(delivered, [])
                self.assertIn(2, syncer.pending_sender_acks)
                syncer.catch_up()
                self.assertEqual(syncer.cursor, 2)
                self.assertEqual(delivered, [1, 2])
                self.assertEqual(syncer.pending_sender_acks, {})
            finally:
                syncer.close()

    def test_strict_ready_and_wrong_room_hint_rejected(self):
        def extra_ready(peer, index):
            peer.recv_text()
            peer.send_text('{"type":"ready","extra":1}')
            hold_until_closed(peer)

        with MockWebSocketServer(extra_ready) as server:
            with self.assertRaises(WebSocketError):
                LiveSubscription.open(server.url, "credential", CONVERSATION, timeout=2.0)

        other_room = "99999999-9999-4999-8999-999999999999"
        with MockWebSocketServer(auth_handler(hints=[hint_frame(1, conversation_id=other_room)])) as server:
            sub = LiveSubscription.open(server.url, "credential", CONVERSATION, timeout=2.0)
            try:
                with self.assertRaises(WebSocketError):
                    sub.recv_hint(timeout=2.0)
            finally:
                sub.close()

    def test_reserved_close_codes_and_partial_frame_timeout_recovery(self):
        def slow_frame(peer, index):
            payload = b"hello"
            raw = bytes((0x81, len(payload))) + payload
            peer.sock.sendall(raw[:3])
            time.sleep(0.15)
            peer.sock.sendall(raw[3:])
            hold_until_closed(peer)

        with MockWebSocketServer(slow_frame) as server:
            conn = WebSocketConnection.connect(server.url + "/v1/ws", timeout=2.0)
            try:
                for bad in (1005, 1006, 1015, 999, 5000):
                    with self.assertRaises(ValueError):
                        conn.close(bad)
                with self.assertRaises(TimeoutError):
                    conn.recv_text(timeout=0.05)
                self.assertEqual(conn.recv_text(timeout=2.0), "hello")
            finally:
                conn.close()

    def test_close_does_not_hang_when_write_lock_held(self):
        with MockWebSocketServer(auth_handler()) as server:
            conn = WebSocketConnection.connect(server.url + "/v1/ws", timeout=2.0)
            conn._write_lock.acquire()
            try:
                started = time.monotonic()
                conn.close()
                self.assertLess(time.monotonic() - started, 1.0)
                # Closing while a writer holds _write_lock must NOT clear _sock
                # underneath it (avoiding AttributeError on concurrent send).
                self.assertIsNotNone(conn._sock)
            finally:
                conn._write_lock.release()
            with self.assertRaises(WebSocketError):
                conn.send_text("after-close")

    def test_reentrant_callback_and_pending_ack_cleared_on_history_commit(self):
        first, second = make_message(1), make_message(2)
        history = FakeHistory([[first, second], [first, second]])
        reentrant_error = []
        syncer_ref = []

        def on_msg(msg):
            if msg["seq"] == 1:
                try:
                    syncer_ref[0].catch_up()
                except RuntimeError as err:
                    reentrant_error.append(err)

        with MockWebSocketServer(auth_handler()) as server:
            syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION,
                                on_message=on_msg)
            syncer_ref.append(syncer)
            try:
                syncer.pending_sender_acks[2] = second
                syncer.start()
                self.assertEqual(len(reentrant_error), 1)
                self.assertEqual([m["seq"] for m in syncer.messages], [1, 2])
                self.assertEqual(syncer.cursor, 2)
                self.assertEqual(syncer.pending_sender_acks, {})
            finally:
                syncer.close()

    def test_ready_timeout_retries_within_reconnect_budget(self):
        attempts = []
        message = make_message(1)

        def flaky_ready(peer, index):
            attempts.append(index)
            peer.recv_text()
            if index == 0:
                peer.send_text('{"type":"ready"}')
                peer.close(WS_CLOSE_UNAVAILABLE, "unavailable")
                return
            if index == 1:
                # Stall past ready timeout once; reconnect must retry!
                time.sleep(0.5)
                return
            peer.send_text('{"type":"ready"}')
            peer.send_text(hint_frame(1))
            hold_until_closed(peer)

        history = FakeHistory([[], [message]])
        with MockWebSocketServer(flaky_ready) as server:
            syncer = RoomSyncer(
                history, server.url + "/v1/ws", CONVERSATION,
                backoff_base=0.05, backoff_max=0.1, timeout=0.25,
            )
            try:
                syncer.start()
                syncer.wait_for_seq(1, timeout=4.0, reconnect=True)
                self.assertEqual(syncer.cursor, 1)
                self.assertGreaterEqual(len(attempts), 3)
            finally:
                syncer.close()

    def test_duplicate_json_keys_and_int64_overflow_rejected(self):
        def dup_hint(peer, index):
            peer.recv_text()
            peer.send_text('{"type":"ready"}')
            peer.send_text(
                '{"type":"hint","hint":{"schema_version":1,"schema_version":1,'
                '"event_id":"00000000-0000-4000-8000-000000000001",'
                '"event_type":"message.created.v1","app":"demo",'
                f'"conversation_id":"{CONVERSATION}","seq":1,'
                '"created_at":"2026-12-04T12:00:00.123456Z"}}'
            )
            hold_until_closed(peer)

        with MockWebSocketServer(dup_hint) as server:
            sub = LiveSubscription.open(server.url, "credential", CONVERSATION, timeout=2.0)
            try:
                with self.assertRaises(WebSocketError):
                    sub.recv_hint(timeout=2.0)
            finally:
                sub.close()

        with MockWebSocketServer(auth_handler(hints=[hint_frame(1 << 63)])) as server:
            sub = LiveSubscription.open(server.url, "credential", CONVERSATION, timeout=2.0)
            try:
                with self.assertRaises(WebSocketError):
                    sub.recv_hint(timeout=2.0)
            finally:
                sub.close()


class RoomHistory:
    """Mutable canonical room: history() reflects sends and recalls as they happen."""

    def __init__(self, *messages):
        self.messages = {}
        self.calls = []  # (after, limit)
        self.error = None
        self.after_snapshot = None
        self.token = lambda: "token"
        self.add(*messages)

    def add(self, *messages):
        for message in messages:
            self.messages[message["seq"]] = message

    def redact(self, seq):
        self.messages[seq] = make_tombstone(seq, self.messages[seq]["created_at"])

    def history(self, conversation_id, after=0, limit=50):
        self.calls.append((after, limit))
        if self.error is not None:
            raise self.error
        page = [self.messages[seq] for seq in sorted(self.messages) if seq > after][:limit]
        if self.after_snapshot is not None:
            self.after_snapshot()
        return page


def dropping_handler(drop, code=WS_CLOSE_SLOW_CONSUMER):
    """Lose the first socket once drop is set (code None cuts TCP); hold later ones."""
    def handler(peer, index):
        peer.recv_text()
        peer.send_text('{"type":"ready"}')
        if index == 0:
            drop.wait(5.0)
            if code is None:
                peer.abort()
            else:
                peer.close(code, "retry")
                hold_until_closed(peer)
            return
        hold_until_closed(peer)
    return handler


def wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("condition was not reached")
        time.sleep(0.001)


def at(clock):
    return f"2026-12-04T{clock}Z"


class SyncerCase(unittest.TestCase):
    def open_syncer(self, history, handler=None, **kwargs):
        server = MockWebSocketServer(handler or auth_handler())
        server.__enter__()
        self.addCleanup(server.shutdown)
        options = {"backoff_base": 0.001, "backoff_max": 0.004, "empty_retry_delay": 0.001}
        options.update(kwargs)
        self.delivered, self.redacted = [], []
        options.setdefault("on_message", self.delivered.append)
        options.setdefault("on_redaction", self.redacted.append)
        syncer = RoomSyncer(history, server.url + "/v1/ws", CONVERSATION, **options)
        self.addCleanup(syncer.close)
        return server, syncer


class RoomSyncerRedactionTest(SyncerCase):
    def test_recall_hint_replaces_in_place_without_cursor_rewind(self):
        send = threading.Event()
        handler = auth_handler(
            after_ready=lambda peer, index: send.wait(5.0),
            hints=[hint_frame(2, event_type="message.redacted.v1")])
        history = RoomHistory(make_message(1), make_message(2), make_message(3))
        _, syncer = self.open_syncer(history, handler)
        syncer.start()
        history.redact(2)
        send.set()
        syncer.wait_for_redaction(2)
        tombstone = history.messages[2]
        self.assertEqual(syncer.messages, [make_message(1), tombstone, make_message(3)])
        self.assertEqual(self.redacted, [tombstone])
        self.assertEqual(len(self.delivered), 3)
        self.assertEqual(syncer.cursor, 3)
        self.assertEqual(syncer.pending_redactions, set())
        self.assertEqual(history.calls, [(0, 50), (1, 1)])

    def test_recall_ahead_of_cursor_arrives_already_redacted(self):
        history = RoomHistory(make_message(1))
        _, syncer = self.open_syncer(history)
        syncer.start()
        history.add(make_tombstone(2))
        syncer._on_hint(recall_hint(2))
        syncer.wait_for_redaction(2)
        self.assertEqual(self.delivered, [make_message(1), make_tombstone(2)])
        self.assertEqual(self.redacted, [])
        self.assertEqual(syncer.cursor, 2)
        self.assertEqual(syncer.pending_redactions, set())
        self.assertEqual(history.calls, [(0, 50), (1, 50)])

    def test_recall_racing_an_in_flight_history_read_is_refetched(self):
        send = threading.Event()
        handler = auth_handler(
            after_ready=lambda peer, index: send.wait(5.0),
            hints=[hint_frame(1, event_type="message.redacted.v1")])
        history = RoomHistory(make_message(1))
        _, syncer = self.open_syncer(history, handler)

        def recall_after_the_snapshot():
            history.after_snapshot = None
            history.redact(1)
            send.set()
            wait_until(lambda: 1 in syncer.pending_redactions)

        history.after_snapshot = recall_after_the_snapshot
        syncer.start()
        self.assertEqual(self.delivered, [make_message(1)])
        self.assertEqual(self.redacted, [make_tombstone(1)])
        self.assertEqual(syncer.messages, [make_tombstone(1)])
        self.assertEqual(syncer.cursor, 1)
        self.assertEqual(history.calls, [(0, 50), (0, 1)])

    def test_duplicate_recall_hints_notify_once(self):
        history = RoomHistory(make_message(1), make_tombstone(2))
        _, syncer = self.open_syncer(history)
        syncer.start()
        history.redact(1)
        first = recall_hint(1)
        self.assertTrue(syncer._on_hint(first))
        self.assertFalse(syncer._on_hint(first))
        syncer.sync_pending()
        for seq in (1, 2):  # already redacted locally, under fresh event ids
            syncer._on_hint(recall_hint(seq, f"00000000-0000-4000-a000-{seq:012x}"))
            syncer.sync_pending()
        self.assertEqual(self.redacted, [make_tombstone(1)])
        self.assertEqual(syncer.pending_redactions, set())
        self.assertEqual(history.calls, [(0, 50), (0, 1)])

    def test_satisfied_wait_still_applies_a_queued_recall(self):
        history = RoomHistory(make_message(1))
        _, syncer = self.open_syncer(history)
        syncer.start()
        history.redact(1)
        syncer._on_hint(recall_hint(1))
        syncer.wait_for_seq(1)
        self.assertEqual(syncer.messages, [make_tombstone(1)])
        self.assertEqual(self.redacted, [make_tombstone(1)])

    def test_recalls_apply_in_seq_order(self):
        history = RoomHistory(make_message(1), make_message(2), make_message(3))
        _, syncer = self.open_syncer(history)
        syncer.start()
        for seq in (3, 1, 2):
            history.redact(seq)
            syncer._on_hint(recall_hint(seq))
        syncer.catch_up()
        self.assertEqual([m["seq"] for m in self.redacted], [1, 2, 3])
        self.assertEqual(syncer.cursor, 3)

    def test_failed_recall_callback_stays_pending_and_retries(self):
        history = RoomHistory(make_message(1))
        calls = []

        def flaky(tombstone):
            calls.append(tombstone)
            if len(calls) == 1:
                raise RuntimeError("transient render error")

        _, syncer = self.open_syncer(history, on_redaction=flaky)
        syncer.start()
        history.redact(1)
        syncer._on_hint(recall_hint(1))
        with self.assertRaisesRegex(RuntimeError, "transient"):
            syncer.sync_pending()
        self.assertEqual(syncer.messages, [make_message(1)])
        self.assertEqual(syncer.pending_redactions, {1})
        syncer.catch_up()
        self.assertEqual(syncer.messages, [make_tombstone(1)])
        self.assertEqual(syncer.pending_redactions, set())
        self.assertEqual(len(calls), 2)

    def test_recall_missing_from_history_raises_sync_gap(self):
        history = RoomHistory(make_message(1))
        _, syncer = self.open_syncer(history, max_empty_retries=2)
        syncer.start()
        syncer._on_hint(recall_hint(1))
        with self.assertRaises(SyncGapError):
            syncer.sync_pending()
        self.assertEqual(history.calls, [(0, 50)] + [(0, 1)] * 3)
        self.assertEqual(syncer.pending_redactions, {1})
        self.assertEqual(self.redacted, [])

    def test_calls_from_on_redaction_cannot_reenter_sync(self):
        history = RoomHistory(make_message(1))
        errors = []

        def reenter(tombstone):
            syncer.wait_for_seq(1)  # already satisfied: returns
            for call in (syncer.catch_up, syncer.sync_pending,
                         lambda: syncer.record_sent_message(make_message(2))):
                try:
                    call()
                except RuntimeError as error:
                    errors.append(error)

        _, syncer = self.open_syncer(history, on_redaction=reenter)
        syncer.start()
        history.redact(1)
        syncer._on_hint(recall_hint(1))
        syncer.sync_pending()
        self.assertEqual(len(errors), 3)
        self.assertEqual(syncer.messages, [make_tombstone(1)])

    def test_recall_below_the_starting_cursor_notifies_once(self):
        history = RoomHistory(make_tombstone(3))
        _, syncer = self.open_syncer(history, cursor=5)
        syncer.start()
        syncer._on_hint(recall_hint(3))
        syncer.wait_for_redaction(3)
        syncer._on_hint(recall_hint(3, "00000000-0000-4000-a000-000000000003"))
        syncer.sync_pending()
        self.assertEqual(self.redacted, [make_tombstone(3)])
        self.assertEqual(syncer.messages, [])
        self.assertEqual(syncer.cursor, 5)
        self.assertEqual(history.calls, [(5, 50), (2, 1)])

    def test_wait_for_redaction_times_out_or_raises_the_terminal_close(self):
        history = RoomHistory(make_message(1))
        drop = threading.Event()
        _, syncer = self.open_syncer(
            history, dropping_handler(drop, WS_CLOSE_NOT_AUTHORIZED))
        syncer.start()
        with self.assertRaisesRegex(TimeoutError, "redaction of seq 1"):
            syncer.wait_for_redaction(1, timeout=0.05)
        drop.set()
        with self.assertRaises(WebSocketClosed) as raised:
            syncer.wait_for_redaction(1)
        self.assertEqual(raised.exception.code, WS_CLOSE_NOT_AUTHORIZED)

    def test_injected_hint_validation(self):
        syncer = RoomSyncer(RoomHistory(), "ws://unused", CONVERSATION, cursor=4)
        legacy = make_hint(5)
        del legacy["event_type"]
        self.assertTrue(syncer._on_hint(legacy))
        self.assertEqual((syncer.max_hint_seq, syncer.pending_redactions), (5, set()))
        self.assertTrue(syncer._on_hint(recall_hint(2)))
        self.assertEqual((syncer.max_hint_seq, syncer.pending_redactions), (5, {2}))
        for event_type in ("message.deleted.v1", ["message.redacted.v1"]):
            with self.assertRaises(WebSocketError):
                syncer._on_hint(dict(make_hint(9), event_type=event_type))
        self.assertEqual(syncer.max_hint_seq, 5)

    def test_history_page_accepts_the_v5_envelope(self):
        history = RoomHistory()
        syncer = RoomSyncer(history, "ws://unused", CONVERSATION)
        history.history = lambda *a, **k: {"messages": [make_message(1)], "last_seq": 1}
        self.assertEqual(syncer._history_page(after=0, limit=1), [make_message(1)])
        history.history = lambda *a, **k: {"last_seq": 1}
        with self.assertRaises(SyncGapError):
            syncer._history_page()

    def test_real_client_applies_a_recall_over_http(self):
        send = threading.Event()
        handler = auth_handler(
            after_ready=lambda peer, index: send.wait(5.0),
            hints=[hint_frame(2, event_type="message.redacted.v1")])
        with HistoryHTTPServer() as http:
            http.messages.extend([make_message(1), make_message(2)])
            _, syncer = self.open_syncer(Client(http.base, lambda: "token"), handler)
            syncer.start()
            with http.lock:
                http.messages[1] = make_tombstone(2)
            send.set()
            syncer.wait_for_redaction(2)
            self.assertEqual(syncer.messages, [make_message(1), make_tombstone(2)])
            self.assertEqual([(after, limit) for _, after, limit in http.requests],
                             [(0, 50), (1, 1)])


class RoomSyncerHealingTest(SyncerCase):
    ROOM = (("12:00:00.000000", 1), ("12:01:00.000000", 2), ("12:01:20.000000", 3))

    def room(self, rows=ROOM):
        return RoomHistory(*[make_message(seq, created_at=at(clock))
                             for clock, seq in rows])

    def test_every_reconnect_heals_unheard_recalls(self):
        for code in (WS_CLOSE_AUTH_FAILED, WS_CLOSE_SERVICE_RESTART,
                     WS_CLOSE_SLOW_CONSUMER, WS_CLOSE_CONNECTION_LIMIT,
                     WS_CLOSE_UNAVAILABLE, None):
            with self.subTest(code=code):
                drop = threading.Event()
                history = self.room()
                tokens = iter(["token-a", "token-b"])
                server, syncer = self.open_syncer(
                    history, dropping_handler(drop, code),
                    token_provider=lambda: next(tokens),
                    # A badly skewed client clock must not move the window.
                    now=lambda: datetime(2099, 1, 1, tzinfo=timezone.utc))
                syncer.start()
                original = history.messages[1]
                history.redact(1)  # older than the window: never refetched
                history.redact(2)
                drop.set()
                syncer.wait_for_redaction(2)
                tombstone = history.messages[2]
                self.assertEqual(self.redacted, [tombstone])
                self.assertEqual(syncer.messages[:2], [original, tombstone])
                self.assertEqual(len(self.delivered), 3)
                self.assertEqual(syncer.cursor, 3)
                self.assertEqual(history.calls, [(0, 50), (1, 50), (3, 50)])
                self.assertEqual(server.connection_count, 2)
                syncer.close()

    def test_window_boundary_is_inclusive_and_configurable(self):
        rows = (("12:00:24.999999", 1), ("12:00:25.000000", 2), ("12:01:00.000000", 3))
        for window, healed in ((35.0, [2, 3]), (35.000001, [1, 2, 3]), (5.0, [3])):
            with self.subTest(window=window):
                drop = threading.Event()
                history = self.room(rows)
                _, syncer = self.open_syncer(
                    history, dropping_handler(drop),
                    redaction_heal_window_seconds=window)
                syncer.start()
                for seq in (1, 2, 3):
                    history.redact(seq)
                drop.set()
                syncer.wait_for_redaction(3)
                self.assertEqual([m["seq"] for m in self.redacted], healed)
                syncer.close()

    def test_window_is_anchored_when_the_stream_is_lost(self):
        drop = threading.Event()
        history = self.room((("12:00:00.000000", 1),))
        _, syncer = self.open_syncer(history, dropping_handler(drop))
        syncer.start()
        drop.set()
        wait_until(lambda: syncer._terminal is not None)
        late = make_message(2, created_at=at("12:10:00.000000"))
        history.add(late)
        self.assertTrue(syncer.record_sent_message(late))
        history.redact(1)
        syncer.wait_for_redaction(1)
        self.assertEqual(syncer.messages, [history.messages[1], late])
        self.assertEqual(history.calls, [(0, 50), (0, 50), (2, 50)])

    def test_healing_pages_and_stops_at_the_cursor(self):
        drop = threading.Event()
        history = RoomHistory(*[make_message(seq) for seq in range(1, 6)])
        _, syncer = self.open_syncer(history, dropping_handler(drop), page_limit=2)
        syncer.start()
        history.redact(1)
        history.redact(4)
        history.add(make_tombstone(6))
        drop.set()
        syncer.wait_for_seq(6)
        self.assertEqual([m["seq"] for m in self.redacted], [1, 4])
        self.assertEqual(self.delivered[-1], make_tombstone(6))
        self.assertEqual(history.calls[3:], [(0, 2), (2, 2), (4, 2), (5, 2)])

    def test_failed_heal_is_retried_by_the_next_wait(self):
        drop = threading.Event()
        history = self.room()
        calls = []

        def flaky(tombstone):
            calls.append(tombstone["seq"])
            if len(calls) == 1:
                raise RuntimeError("transient render error")

        server, syncer = self.open_syncer(
            history, dropping_handler(drop), on_redaction=flaky)
        syncer.start()
        history.redact(3)
        drop.set()
        with self.assertRaisesRegex(RuntimeError, "transient"):
            syncer.wait_for_redaction(3)
        syncer.wait_for_redaction(3)
        self.assertEqual(calls, [3, 3])
        self.assertEqual(syncer.messages[2], history.messages[3])
        self.assertEqual(server.connection_count, 2)

    def test_reconnect_without_recent_live_messages_skips_healing(self):
        drop = threading.Event()
        history = RoomHistory(make_tombstone(1))
        _, syncer = self.open_syncer(history, dropping_handler(drop))
        syncer.start()
        drop.set()
        wait_until(lambda: syncer._terminal is not None)
        history.add(make_message(2))
        syncer.wait_for_seq(2)
        self.assertEqual(history.calls, [(0, 50), (1, 50)])

    def test_buffered_ack_never_resurrects_a_message_recalled_while_offline(self):
        for held in (0, 1):  # a stream lost before or after the first message
            with self.subTest(held=held):
                drop = threading.Event()
                earlier = [make_message(seq) for seq in range(1, held + 1)]
                history = RoomHistory(*earlier)
                _, syncer = self.open_syncer(
                    history, dropping_handler(drop), page_limit=1)
                syncer.start()
                middle, sent = make_message(held + 1), make_message(held + 2)
                self.assertFalse(syncer.record_sent_message(sent))
                drop.set()
                wait_until(lambda: syncer._terminal is not None)
                tombstone = make_tombstone(held + 2)
                history.add(middle, tombstone)
                syncer.wait_for_seq(held + 2)
                self.assertEqual(self.delivered, earlier + [middle, tombstone])
                self.assertEqual(syncer.pending_sender_acks, {})
                syncer.close()

    def test_canonical_history_supersedes_a_buffered_ack(self):
        history = RoomHistory(make_message(1))
        _, syncer = self.open_syncer(history)
        syncer.start()
        self.assertFalse(syncer.record_sent_message(make_message(3)))
        history.add(make_message(2), make_tombstone(3))
        syncer._on_hint(make_hint(2))
        syncer.sync_pending()
        self.assertEqual(self.delivered,
                         [make_message(1), make_message(2), make_tombstone(3)])


class RoomSyncerUnavailableRoomTest(SyncerCase):
    def gone(self):
        return MessagingError(404, "unavailable")

    def assert_closed(self, syncer):
        self.assertIsNone(syncer._ws)
        self.assertIsNone(syncer._reader_thread)

    def test_reconnect_stops_and_stays_stopped(self):
        drop = threading.Event()
        history = RoomHistory()
        server, syncer = self.open_syncer(
            history, dropping_handler(drop, WS_CLOSE_UNAVAILABLE))
        syncer.start()
        history.error = self.gone()
        drop.set()
        started = time.monotonic()
        with self.assertRaises(MessagingError) as raised:
            syncer.wait_for_seq(1, timeout=5.0)
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertEqual((raised.exception.status, raised.exception.code),
                         (404, "unavailable"))
        self.assert_closed(syncer)
        calls = len(history.calls)
        for wait in (syncer.wait_for_seq, syncer.wait_for_redaction):
            with self.assertRaises(MessagingError):
                wait(1, timeout=5.0)
        self.assertEqual(len(history.calls), calls)
        self.assertEqual(server.connection_count, 2)

    def test_live_socket_is_closed_on_fetch_and_recall_paths(self):
        for hint in (make_hint(2), recall_hint(1)):
            with self.subTest(event_type=hint["event_type"]):
                history = RoomHistory(make_message(1))
                server, syncer = self.open_syncer(history)
                syncer.start()
                history.error = self.gone()
                syncer._on_hint(hint)
                with self.assertRaises(MessagingError):
                    syncer.wait_for_redaction(1)
                self.assert_closed(syncer)
                self.assertEqual(server.connection_count, 1)
                syncer.close()

    def test_initial_catch_up_closes_the_syncer(self):
        history = RoomHistory()
        history.error = self.gone()
        _, syncer = self.open_syncer(history)
        with self.assertRaises(MessagingError):
            syncer.start()
        self.assert_closed(syncer)

    def test_other_history_errors_are_not_terminal(self):
        history = RoomHistory()
        server, syncer = self.open_syncer(history)
        syncer.start()
        history.error = MessagingError(503, "storage_unavailable")
        syncer._on_hint(make_hint(1))
        with self.assertRaises(MessagingError):
            syncer.wait_for_seq(1)
        history.error = None
        history.add(make_message(1))
        syncer.wait_for_seq(1)
        self.assertEqual(syncer.cursor, 1)
        self.assertEqual(server.connection_count, 1)

    def test_terminal_close_on_reconnect_stays_stopped(self):
        drop = threading.Event()
        history = RoomHistory()

        def handler(peer, index):
            peer.recv_text()
            if index == 0:
                peer.send_text('{"type":"ready"}')
                drop.wait(timeout=5.0)
                peer.close(WS_CLOSE_UNAVAILABLE, "unavailable")
                hold_until_closed(peer)
                return
            peer.close(WS_CLOSE_NOT_AUTHORIZED, "not authorized")
            hold_until_closed(peer)

        server, syncer = self.open_syncer(history, handler)
        syncer.start()
        drop.set()
        with self.assertRaises(WebSocketClosed) as raised:
            syncer.wait_for_seq(1, timeout=5.0)
        self.assertEqual(raised.exception.code, WS_CLOSE_NOT_AUTHORIZED)
        self.assertEqual(server.connection_count, 2)
        for wait in (syncer.wait_for_seq, syncer.wait_for_redaction):
            with self.assertRaises(WebSocketClosed) as again:
                wait(1, timeout=5.0)
            self.assertEqual(again.exception.code, WS_CLOSE_NOT_AUTHORIZED)
        self.assertEqual(server.connection_count, 2)

    def test_empty_room_drop_anchors_offline_sender_ack_for_healing(self):
        drop = threading.Event()
        history = RoomHistory()
        server, syncer = self.open_syncer(
            history, dropping_handler(drop, WS_CLOSE_UNAVAILABLE))
        syncer.start()
        drop.set()
        wait_until(lambda: syncer._terminal is not None)
        first = make_message(1, created_at=at("12:00:00.000000"))
        second = make_message(2, created_at=at("12:10:00.000000"))
        self.assertTrue(syncer.record_sent_message(first))
        self.assertTrue(syncer.record_sent_message(second))
        tombstone = make_tombstone(1, created_at=at("12:00:00.000000"))
        history.add(tombstone, second)
        syncer.wait_for_redaction(1, timeout=5.0)
        self.assertEqual(syncer.messages, [tombstone, second])
        self.assertEqual(self.redacted, [tombstone])
        self.assertEqual(server.connection_count, 2)

    def test_unsatisfied_reentrant_wait_in_callback_fails_fast(self):
        history = RoomHistory(make_message(1))
        errors = []
        _, syncer = self.open_syncer(history)

        def on_msg(_msg):
            try:
                syncer.wait_for_seq(2, timeout=5.0)
            except RuntimeError as exc:
                errors.append(exc)

        syncer.on_message = on_msg
        started = time.monotonic()
        syncer.start()
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertEqual(len(errors), 1)
        self.assertIn("reentrant", str(errors[0]))

    def test_transient_forward_catchup_failure_after_reconnect_retries(self):
        drop = threading.Event()
        history = RoomHistory(make_message(1, created_at=at("12:00:00.000000")))
        server, syncer = self.open_syncer(
            history, dropping_handler(drop, WS_CLOSE_UNAVAILABLE))
        syncer.start()
        drop.set()
        wait_until(lambda: syncer._terminal is not None)
        second = make_message(2, created_at=at("12:00:10.000000"))
        history.add(second)
        real_history = history.history
        fail_once = {"done": False}

        def flaky_history(room, after=0, limit=50):
            if after == 1 and not fail_once["done"]:
                fail_once["done"] = True
                raise MessagingError(503, "storage_unavailable")
            return real_history(room, after=after, limit=limit)

        history.history = flaky_history
        with self.assertRaises(MessagingError) as raised:
            syncer.wait_for_seq(2, timeout=5.0)
        self.assertEqual(raised.exception.status, 503)
        self.assertEqual(server.connection_count, 2)
        # No new WS hint arrives, yet wait_for_seq must still retry forward catch-up.
        syncer.wait_for_seq(2, timeout=5.0)
        self.assertEqual(syncer.cursor, 2)
        self.assertEqual(self.delivered[-1], second)
        self.assertEqual(server.connection_count, 2)


class HistoryHTTPServer:
    """Threaded HTTP history server backed by a mutable message list."""

    def __init__(self):
        self.messages = []
        self.requests = []
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                parsed = urlsplit(self.path)
                query = parse_qs(parsed.query)
                after = int(query.get("after", ["0"])[0])
                limit = int(query.get("limit", ["50"])[0])
                with outer.lock:
                    messages = [message for message in outer.messages
                                if message["seq"] > after][:limit]
                    outer.requests.append((parsed.path, after, limit))
                    last_seq = max((m["seq"] for m in outer.messages), default=0)
                body = json.dumps({"messages": messages,
                                   "last_seq": last_seq}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self.base = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(
            target=self._server.serve_forever, name="mock-history-http", daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)
        return False


SUBSCRIPTION_ID = "44444444-4444-4444-8444-444444444444"
DURABLE_EVENT_ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
DURABLE_LEASE_TOKEN = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"


def durable_delivery(event_id=DURABLE_EVENT_ID, lease_token=DURABLE_LEASE_TOKEN,
                     event_type="message.created.v1"):
    return {
        "event_id": event_id,
        "event_seq": 1,
        "event_type": event_type,
        "conversation_id": CONVERSATION,
        "conversation_kind": "group",
        "seq": 1,
        "created_at": "2026-12-15T05:00:00.000000Z",
        "attempt_count": 1,
        "lease_token": lease_token,
        "leased_until": "2026-12-15T05:00:30.000000Z",
    }


def lease_response(deliveries, has_more=False, ack_seq=4):
    return {
        "deliveries": list(deliveries),
        "scan_seq": 5,
        "ack_seq": ack_seq,
        "last_event_seq": 5,
        "has_more": has_more,
    }


class SubscriptionClientTest(ClientTest):
    def test_create_subscription_defaults_and_explicit_body(self):
        client = self.make_client()
        subscription = {
            "id": SUBSCRIPTION_ID,
            "name": "default",
            "principal": "agent:echo",
            "scope_kind": "member",
            "event_types": sorted(KNOWN_DURABLE_EVENT_TYPES),
            "start_mode": "head",
            "start_seq": 0,
            "created_head_seq": 0,
            "scan_seq": 0,
            "ack_seq": 0,
            "trim_seq": 0,
            "last_event_seq": 0,
            "cursor_expired": False,
            "lag_events": 0,
            "pending_count": 0,
            "active_leases": 0,
            "quarantined_count": 0,
            "max_attempts": 5,
            "default_visibility_ms": 30000,
            "created_at": "2026-12-15T05:00:00.000000Z",
            "updated_at": "2026-12-15T05:00:00.000000Z",
        }
        client.http.respond(201, json.dumps(subscription).encode("utf-8"))
        self.assertEqual(client.create_subscription("agent-token"), subscription)
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, "http://example.test/v1/subscriptions")
        self.assertEqual(self.body_of(client), {})
        self.assertEqual(self.header(req, "Authorization"), "Bearer agent-token")
        self.assertEqual(self.header(req, "Content-Type"), "application/json")

        client.http.respond(200, json.dumps(subscription).encode("utf-8"))
        result = client.create_subscription(
            "agent-token", name="inbox", scope_kind="member",
            event_types=["message.created.v1"], start_mode="join_floor",
            max_attempts=7, default_visibility_ms=15000)
        self.assertEqual(result, subscription)
        self.assertEqual(self.body_of(client), {
            "name": "inbox",
            "scope_kind": "member",
            "event_types": ["message.created.v1"],
            "start_mode": "join_floor",
            "max_attempts": 7,
            "default_visibility_ms": 15000,
        })

        client.http.respond(201, json.dumps(subscription).encode("utf-8"))
        client.create_subscription("agent-token", name=None, scope_kind=None,
                                   event_types=None, start_mode=None,
                                   max_attempts=None, default_visibility_ms=None)
        self.assertEqual(self.body_of(client), {})

    def test_explicit_token_does_not_consult_provider(self):
        client = self.make_client()
        client.token = lambda: (_ for _ in ()).throw(
            AssertionError("token provider must not be called"))
        client.http.respond(204, b"")
        self.assertIsNone(client.delete_subscription("explicit-token", SUBSCRIPTION_ID))
        req = self.last(client)
        self.assertEqual(self.header(req, "Authorization"), "Bearer explicit-token")

    def test_list_get_delete_and_path_quoting(self):
        client = self.make_client()
        envelope = {"subscriptions": [{"id": SUBSCRIPTION_ID}]}
        client.http.respond(200, json.dumps(envelope).encode("utf-8"))
        self.assertEqual(client.list_subscriptions("agent-token"), envelope)
        req = self.last(client)
        self.assertEqual(req.get_method(), "GET")
        self.assertEqual(req.full_url, "http://example.test/v1/subscriptions")
        self.assertIsNone(req.data)
        self.assertEqual(self.header(req, "Authorization"), "Bearer agent-token")

        subscription = {"id": "sub-1"}
        client.http.respond(200, json.dumps(subscription).encode("utf-8"))
        self.assertEqual(
            client.get_subscription("agent-token", "sub/1 ?#"), subscription)
        self.assertEqual(
            self.last(client).full_url,
            "http://example.test/v1/subscriptions/sub%2F1%20%3F%23")

        client.http.respond(204, b"")
        self.assertIsNone(client.delete_subscription("agent-token", "sub/1 ?#"))
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(
            req.full_url,
            "http://example.test/v1/subscriptions/sub%2F1%20%3F%23/delete")
        self.assertIsNone(req.data)

    def test_lease_deliveries_bodies_and_never_retries_timeout(self):
        client = self.make_client()
        lease = lease_response([])
        client.http.respond(200, json.dumps(lease).encode("utf-8"))
        self.assertEqual(
            client.lease_deliveries("agent-token", SUBSCRIPTION_ID), lease)
        req = self.last(client)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(
            req.full_url,
            f"http://example.test/v1/subscriptions/{SUBSCRIPTION_ID}/lease")
        self.assertEqual(self.body_of(client), {})

        client.http.respond(200, json.dumps(lease).encode("utf-8"))
        client.lease_deliveries("agent-token", SUBSCRIPTION_ID, limit=25,
                                visibility_ms=45000)
        self.assertEqual(self.body_of(client), {
            "limit": 25, "visibility_ms": 45000})

        calls_before = len(client.http.calls)
        client.http.network("timed out")
        with self.assertRaises(URLError):
            client.lease_deliveries("agent-token", SUBSCRIPTION_ID, limit=5)
        self.assertEqual(len(client.http.calls), calls_before + 1)

    def test_ack_nack_extend_quarantine_and_reset_bodies(self):
        client = self.make_client()
        items = [{"event_id": DURABLE_EVENT_ID,
                  "lease_token": DURABLE_LEASE_TOKEN}]
        ack = {"results": [{"event_id": DURABLE_EVENT_ID, "status": "acked"}],
               "ack_seq": 6}
        client.http.respond(200, json.dumps(ack).encode("utf-8"))
        self.assertEqual(
            client.ack_deliveries("agent-token", SUBSCRIPTION_ID, items), ack)
        self.assertEqual(
            self.last(client).full_url,
            f"http://example.test/v1/subscriptions/{SUBSCRIPTION_ID}/ack")
        self.assertEqual(self.body_of(client), {"items": items})

        nack = {"event_id": DURABLE_EVENT_ID, "state": "pending", "ack_seq": 5}
        client.http.respond(200, json.dumps(nack).encode("utf-8"))
        client.nack_delivery("agent-token", SUBSCRIPTION_ID,
                             DURABLE_EVENT_ID, DURABLE_LEASE_TOKEN)
        self.assertEqual(self.body_of(client), {
            "event_id": DURABLE_EVENT_ID,
            "lease_token": DURABLE_LEASE_TOKEN,
        })
        self.assertEqual(
            self.last(client).full_url,
            f"http://example.test/v1/subscriptions/{SUBSCRIPTION_ID}/nack")

        client.http.respond(200, json.dumps(nack).encode("utf-8"))
        client.nack_delivery(
            "agent-token", SUBSCRIPTION_ID, DURABLE_EVENT_ID,
            DURABLE_LEASE_TOKEN, action="retry", retry_after_ms=5000,
            error_code="temporary_failure")
        self.assertEqual(self.body_of(client), {
            "event_id": DURABLE_EVENT_ID,
            "lease_token": DURABLE_LEASE_TOKEN,
            "action": "retry",
            "retry_after_ms": 5000,
            "error_code": "temporary_failure",
        })

        extended = {"event_id": DURABLE_EVENT_ID,
                    "leased_until": "2026-12-15T05:01:00.000000Z"}
        client.http.respond(200, json.dumps(extended).encode("utf-8"))
        client.extend_delivery("agent-token", SUBSCRIPTION_ID,
                               DURABLE_EVENT_ID, DURABLE_LEASE_TOKEN)
        self.assertEqual(self.body_of(client), {
            "event_id": DURABLE_EVENT_ID,
            "lease_token": DURABLE_LEASE_TOKEN,
        })
        client.http.respond(200, json.dumps(extended).encode("utf-8"))
        client.extend_delivery("agent-token", SUBSCRIPTION_ID,
                               DURABLE_EVENT_ID, DURABLE_LEASE_TOKEN,
                               visibility_ms=60000)
        self.assertEqual(self.body_of(client), {
            "event_id": DURABLE_EVENT_ID,
            "lease_token": DURABLE_LEASE_TOKEN,
            "visibility_ms": 60000,
        })

        page = {"items": [], "next_cursor": "n2"}
        client.http.respond(200, json.dumps(page).encode("utf-8"))
        self.assertEqual(
            client.list_quarantine("agent-token", "s/1"), page)
        req = self.last(client)
        self.assertEqual(
            req.full_url,
            "http://example.test/v1/subscriptions/s%2F1/quarantine")
        self.assertIsNone(req.data)

        client.http.respond(200, json.dumps(page).encode("utf-8"))
        client.list_quarantine("agent-token", SUBSCRIPTION_ID, limit=50,
                               cursor="cURSOR")
        self.assertEqual(
            self.last(client).full_url,
            f"http://example.test/v1/subscriptions/{SUBSCRIPTION_ID}/quarantine"
            "?limit=50&cursor=cURSOR")

        client.http.respond(204, b"")
        self.assertIsNone(client.requeue_delivery(
            "agent-token", SUBSCRIPTION_ID, "evt/../id?x"))
        req = self.last(client)
        self.assertEqual(
            req.full_url,
            f"http://example.test/v1/subscriptions/{SUBSCRIPTION_ID}"
            "/quarantine/evt%2F..%2Fid%3Fx/requeue")
        self.assertIsNone(req.data)

        reset = {"id": SUBSCRIPTION_ID, "start_mode": "join_floor"}
        client.http.respond(200, json.dumps(reset).encode("utf-8"))
        self.assertEqual(
            client.reset_subscription("agent-token", SUBSCRIPTION_ID,
                                      "join_floor"),
            reset)
        self.assertEqual(self.body_of(client), {"start_mode": "join_floor"})

    def test_f8_typed_error_mapping_and_hierarchy(self):
        cases = [
            ("lease_deliveries", (410, "cursor_expired"), CursorExpiredError),
            ("nack_delivery", (409, "lease_lost"), LeaseLostError),
            ("requeue_delivery", (409, "not_quarantined"), NotQuarantinedError),
            ("create_subscription", (409, "key_conflict"), MessagingError),
            ("list_subscriptions", (403, "scope_denied"), MessagingError),
            ("get_subscription", (404, "unavailable"), MessagingError),
        ]
        for operation, (status, code), expected_type in cases:
            with self.subTest(operation=operation, code=code):
                client = self.make_client()
                client.http.error(
                    status, json.dumps({"error": code}).encode("utf-8"))
                with self.assertRaises(expected_type) as raised:
                    if operation == "lease_deliveries":
                        client.lease_deliveries("agent-token", SUBSCRIPTION_ID)
                    elif operation == "nack_delivery":
                        client.nack_delivery(
                            "agent-token", SUBSCRIPTION_ID,
                            DURABLE_EVENT_ID, DURABLE_LEASE_TOKEN)
                    elif operation == "requeue_delivery":
                        client.requeue_delivery(
                            "agent-token", SUBSCRIPTION_ID, DURABLE_EVENT_ID)
                    elif operation == "create_subscription":
                        client.create_subscription("agent-token")
                    elif operation == "list_subscriptions":
                        client.list_subscriptions("agent-token")
                    else:
                        client.get_subscription("agent-token", SUBSCRIPTION_ID)
                self.assertIsInstance(raised.exception, MessagingError)
                self.assertIs(type(raised.exception), expected_type)
                self.assertEqual(
                    (raised.exception.status, raised.exception.code),
                    (status, code))


class DedupeDeliveriesTest(unittest.TestCase):
    def test_splits_fresh_and_duplicate_preserving_order(self):
        deliveries = [
            {"event_id": "e1"},
            {"event_id": "e2"},
            {"event_id": "e2"},
            {"event_id": "e3"},
        ]
        fresh, duplicate = dedupe_deliveries(
            deliveries, lambda event_id: event_id == "e1")
        self.assertEqual([d["event_id"] for d in fresh], ["e2", "e3"])
        self.assertEqual([d["event_id"] for d in duplicate], ["e1", "e2"])


class ScriptedDurableClient:
    """In-memory scripted stand-in for Client subscription methods."""

    def __init__(self, leases=None):
        self.leases = collections.deque(leases or [])
        self.calls = []
        self.lock = threading.Lock()
        self.ack_errors = collections.deque()
        self.ack_responses = collections.deque()
        self.ack_calls = []
        self.nack_calls = []
        self.reset_calls = []
        self.lease_calls = 0
        self.extend_count = 0
        self.extend_threads = []
        self.lease_event = threading.Event()
        self.extend_event = threading.Event()

    def lease_deliveries(self, token, sub_id, limit=None, visibility_ms=None):
        with self.lock:
            self.lease_calls += 1
            self.calls.append(("lease", token, sub_id, limit, visibility_ms))
            self.lease_event.set()
            if self.leases:
                item = self.leases.popleft()
            else:
                item = lease_response([])
        if isinstance(item, BaseException):
            raise item
        return item

    def ack_deliveries(self, token, sub_id, items):
        items_copy = [dict(item) for item in items]
        with self.lock:
            self.ack_calls.append(items_copy)
            self.calls.append(("ack", token, sub_id, items_copy))
            error = self.ack_errors.popleft() if self.ack_errors else None
            response = None
            if error is None:
                if self.ack_responses:
                    response = self.ack_responses.popleft()
                else:
                    response = {
                        "results": [
                            {"event_id": item["event_id"], "status": "acked"}
                            for item in items_copy
                        ],
                        "ack_seq": 10,
                    }
        if error is not None:
            raise error
        return response

    def nack_delivery(self, token, sub_id, event_id, lease_token, action=None,
                      retry_after_ms=None, error_code=None):
        record = {
            "token": token,
            "sub_id": sub_id,
            "event_id": event_id,
            "lease_token": lease_token,
            "action": action,
            "retry_after_ms": retry_after_ms,
            "error_code": error_code,
        }
        with self.lock:
            self.nack_calls.append(record)
            self.calls.append(("nack", dict(record)))
        return {"event_id": event_id, "state": "pending", "ack_seq": 11}

    def extend_delivery(self, token, sub_id, event_id, lease_token,
                        visibility_ms=None):
        with self.lock:
            self.extend_count += 1
            self.extend_threads.append(threading.current_thread().name)
            self.calls.append((
                "extend", token, sub_id, event_id, lease_token, visibility_ms))
            self.extend_event.set()
        return {
            "event_id": event_id,
            "leased_until": "2026-12-15T05:01:00.000000Z",
        }

    def reset_subscription(self, token, sub_id, start_mode):
        with self.lock:
            self.reset_calls.append((token, sub_id, start_mode))
            self.calls.append(("reset", token, sub_id, start_mode))
        raise AssertionError("DurableConsumer must never auto-reset")


class DurableConsumerTest(unittest.TestCase):
    def make_consumer(self, client, on_batch, **kwargs):
        return DurableConsumer(
            client, SUBSCRIPTION_ID, lambda: "agent-token", on_batch, **kwargs)

    def test_run_once_acks_all_known_deliveries_by_default(self):
        deliveries = [
            durable_delivery("e1", "lease-e1"),
            durable_delivery("e2", "lease-e2", event_type="member.added.v1"),
        ]
        client = ScriptedDurableClient([lease_response(deliveries)])
        batches = []

        def on_batch(batch):
            batches.append([d["event_id"] for d in batch])
            return None

        summary = self.make_consumer(client, on_batch, limit=7,
                                     visibility_ms=30000).run_once()
        self.assertEqual(batches, [["e1", "e2"]])
        self.assertEqual(summary, {
            "leased": 2,
            "acked": 2,
            "nacked": 0,
            "lease_lost": 0,
            "unknown": 0,
            "has_more": False,
            "ack_seq": 10,
        })
        self.assertEqual(client.calls[0],
                         ("lease", "agent-token", SUBSCRIPTION_ID, 7, 30000))
        self.assertEqual(client.ack_calls, [[
            {"event_id": "e1", "lease_token": "lease-e1"},
            {"event_id": "e2", "lease_token": "lease-e2"},
        ]])
        self.assertEqual(client.nack_calls, [])

    def test_transactional_dedupe_acks_replayed_duplicates(self):
        deliveries = [
            durable_delivery("e1", "lease-e1"),
            durable_delivery("e2", "lease-e2"),
        ]
        client = ScriptedDurableClient([
            lease_response(deliveries),
            lease_response(deliveries),
        ])
        processed = set(["e1"])
        delivered_fresh = []
        duplicate_batches = []

        def on_batch(batch):
            fresh, duplicate = dedupe_deliveries(
                batch, lambda event_id: event_id in processed)
            duplicate_batches.append([d["event_id"] for d in duplicate])
            for delivery in fresh:
                processed.add(delivery["event_id"])
                delivered_fresh.append(delivery["event_id"])
            return None

        consumer = self.make_consumer(client, on_batch)
        first = consumer.run_once()
        second = consumer.run_once()
        self.assertEqual(delivered_fresh, ["e2"])
        self.assertEqual(duplicate_batches, [["e1"], ["e1", "e2"]])
        self.assertEqual(first["acked"], 2)
        self.assertEqual(second["acked"], 2)
        self.assertEqual(len(client.ack_calls), 2)
        self.assertEqual(
            [item["event_id"] for item in client.ack_calls[1]], ["e1", "e2"])

    def test_on_batch_exception_nacks_known_retry_and_keeps_original_error(self):
        deliveries = [
            durable_delivery("e1", "lease-e1"),
            durable_delivery("e2", "lease-e2"),
        ]
        client = ScriptedDurableClient([lease_response(deliveries)])

        def on_batch(batch):
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError) as raised:
            self.make_consumer(client, on_batch).run_once()
        self.assertEqual(str(raised.exception), "boom")
        self.assertEqual(client.ack_calls, [])
        self.assertEqual(len(client.nack_calls), 2)
        for record, event_id, token in zip(
                client.nack_calls, ("e1", "e2"),
                ("lease-e1", "lease-e2")):
            self.assertEqual(record["event_id"], event_id)
            self.assertEqual(record["lease_token"], token)
            self.assertEqual(record["action"], "retry")

    def test_explicit_retry_and_quarantine_dispositions(self):
        deliveries = [
            durable_delivery(f"e{i}", f"lease-e{i}") for i in range(1, 6)
        ]
        client = ScriptedDurableClient([lease_response(deliveries)])

        def on_batch(batch):
            return {
                "e1": "ack",
                "e2": "retry",
                "e3": ("retry", 1500, "temporary_failure"),
                "e4": "quarantine",
                "e5": ("quarantine", "bad_payload"),
            }

        summary = self.make_consumer(client, on_batch).run_once()
        self.assertEqual(summary, {
            "leased": 5,
            "acked": 1,
            "nacked": 4,
            "lease_lost": 0,
            "unknown": 0,
            "has_more": False,
            "ack_seq": 11,
        })
        self.assertEqual(client.ack_calls, [[
            {"event_id": "e1", "lease_token": "lease-e1"}]])
        self.assertEqual(
            [(c["event_id"], c["action"], c["retry_after_ms"], c["error_code"])
             for c in client.nack_calls],
            [
                ("e2", "retry", None, None),
                ("e3", "retry", 1500, "temporary_failure"),
                ("e4", "quarantine", None, None),
                ("e5", "quarantine", None, "bad_payload"),
            ])

    def test_list_dispositions_positional_and_event_id_pairs(self):
        deliveries = [
            durable_delivery("e1", "lease-e1"),
            durable_delivery("e2", "lease-e2"),
        ]
        client = ScriptedDurableClient([lease_response(deliveries)])
        summary = self.make_consumer(
            client, lambda batch: ["ack", ("retry", 2500, "busy")]).run_once()
        self.assertEqual(summary["acked"], 1)
        self.assertEqual(summary["nacked"], 1)
        self.assertEqual(client.nack_calls[0]["retry_after_ms"], 2500)
        self.assertEqual(client.nack_calls[0]["error_code"], "busy")

        client = ScriptedDurableClient([lease_response(deliveries)])
        summary = self.make_consumer(
            client, lambda batch: [("e1", "ack"), ("e2", "quarantine")]
        ).run_once()
        self.assertEqual(summary["acked"], 1)
        self.assertEqual(summary["nacked"], 1)
        self.assertEqual(client.nack_calls[0]["action"], "quarantine")

    def test_unknown_event_types_bypass_batch_and_ack_cleanly(self):
        unknown = durable_delivery(
            "future-1", "lease-future", event_type="future.event.v9")
        known = durable_delivery("e1", "lease-e1")
        client = ScriptedDurableClient([lease_response([unknown, known])])
        unknown_seen = []
        batches = []

        def on_batch(batch):
            batches.append([d["event_id"] for d in batch])
            self.assertEqual(batches[-1], ["e1"])
            return None

        summary = self.make_consumer(
            client, on_batch, on_unknown_event=unknown_seen.append).run_once()
        self.assertEqual([d["event_id"] for d in unknown_seen], ["future-1"])
        self.assertEqual(batches, [["e1"]])
        self.assertEqual(summary, {
            "leased": 2,
            "acked": 2,
            "nacked": 0,
            "lease_lost": 0,
            "unknown": 1,
            "has_more": False,
            "ack_seq": 10,
        })
        self.assertEqual(client.ack_calls, [[
            {"event_id": "future-1", "lease_token": "lease-future"},
            {"event_id": "e1", "lease_token": "lease-e1"},
        ]])

        unknown_only = ScriptedDurableClient([
            lease_response([unknown]),
        ])
        batch_calls = []
        summary = self.make_consumer(
            unknown_only, lambda batch: batch_calls.append(batch)).run_once()
        self.assertEqual(batch_calls, [])
        self.assertEqual(summary["unknown"], 1)
        self.assertEqual(summary["acked"], 1)
        self.assertEqual(len(unknown_only.ack_calls), 1)

        custom_client = ScriptedDurableClient([
            lease_response([durable_delivery(
                "e1", "lease-e1", event_type="member.added.v1")]),
        ])
        custom_seen = []
        summary = self.make_consumer(
            custom_client, lambda batch: self.fail("on_batch must not run"),
            known_event_types={"message.created.v1"},
            on_unknown_event=custom_seen.append).run_once()
        self.assertEqual(summary["unknown"], 1)
        self.assertEqual(len(custom_seen), 1)

    def test_heartbeat_extends_during_batch_and_stops_before_ack(self):
        delivery = durable_delivery("e1", "lease-e1")
        client = ScriptedDurableClient([lease_response([delivery])])
        main_thread = threading.current_thread().name

        def on_batch(batch):
            self.assertTrue(
                client.extend_event.wait(timeout=2.0),
                "heartbeat thread did not call extend_delivery")
            return None

        summary = self.make_consumer(
            client, on_batch, heartbeat_interval=0.01,
            visibility_ms=40000).run_once()
        self.assertEqual(summary["acked"], 1)
        self.assertGreaterEqual(client.extend_count, 1)
        self.assertTrue(client.extend_threads)
        for name in client.extend_threads:
            self.assertEqual(name, "durable-consumer-heartbeat")
            self.assertNotEqual(name, main_thread)
        kinds = [call[0] for call in client.calls]
        ack_index = kinds.index("ack")
        self.assertIn("extend", kinds[:ack_index])
        self.assertNotIn("extend", kinds[ack_index + 1:])
        extend_calls = [call for call in client.calls if call[0] == "extend"]
        self.assertTrue(all(call[5] == 40000 for call in extend_calls))

    def test_heartbeat_stops_before_nack_on_batch_failure(self):
        delivery = durable_delivery("e1", "lease-e1")
        client = ScriptedDurableClient([lease_response([delivery])])

        def on_batch(batch):
            self.assertTrue(client.extend_event.wait(timeout=2.0))
            raise RuntimeError("handler failed")

        with self.assertRaises(RuntimeError):
            self.make_consumer(
                client, on_batch, heartbeat_interval=0.01).run_once()
        self.assertGreaterEqual(client.extend_count, 1)
        self.assertEqual(len(client.nack_calls), 1)
        self.assertEqual(client.nack_calls[0]["action"], "retry")
        self.assertEqual(client.ack_calls, [])
        kinds = [call[0] for call in client.calls]
        nack_index = kinds.index("nack")
        self.assertNotIn("extend", kinds[nack_index + 1:])

    def test_cursor_expired_fails_closed_from_run_and_forever(self):
        for run_forever in (False, True):
            with self.subTest(run_forever=run_forever):
                client = ScriptedDurableClient([
                    CursorExpiredError(410, "cursor_expired"),
                ])
                errors = []
                batches = []
                consumer = self.make_consumer(
                    client, lambda batch: batches.append(batch),
                    on_error=errors.append)
                with self.assertRaises(CursorExpiredError) as raised:
                    if run_forever:
                        consumer.run_forever()
                    else:
                        consumer.run_once()
                self.assertEqual(
                    (raised.exception.status, raised.exception.code),
                    (410, "cursor_expired"))
                self.assertEqual(client.lease_calls, 1)
                self.assertEqual(client.reset_calls, [])
                self.assertEqual(client.ack_calls, [])
                self.assertEqual(client.nack_calls, [])
                if run_forever:
                    self.assertEqual(errors, [])
                self.assertEqual(batches, [])

    def test_uncertain_lease_timeout_is_never_auto_retried(self):
        client = ScriptedDurableClient([URLError("timed out")])
        with self.assertRaises(URLError):
            self.make_consumer(client, lambda batch: None).run_once()
        self.assertEqual(client.lease_calls, 1)
        self.assertEqual(client.ack_calls, [])
        self.assertEqual(client.nack_calls, [])
        self.assertEqual(client.reset_calls, [])

        client = ScriptedDurableClient([URLError("timed out")])
        errors = []
        consumer = self.make_consumer(client, lambda batch: None)
        consumer.on_error = lambda error: (errors.append(error),
                                           consumer.stop())
        consumer.run_forever()
        self.assertEqual(len(errors), 1)
        self.assertEqual(client.lease_calls, 1)
        self.assertEqual(client.reset_calls, [])

        client = ScriptedDurableClient([URLError("timed out")])
        with self.assertRaises(URLError):
            self.make_consumer(client, lambda batch: None).run_forever()
        self.assertEqual(client.lease_calls, 1)

    def test_ack_retries_transient_errors_and_handles_already_acked(self):
        deliveries = [
            durable_delivery("e1", "lease-e1"),
            durable_delivery("e2", "lease-e2"),
        ]
        client = ScriptedDurableClient([lease_response(deliveries)])
        client.ack_errors.extend([
            URLError("dropped response"),
            MessagingError(503, "storage_unavailable"),
        ])
        client.ack_responses.append({
            "results": [
                {"event_id": "e1", "status": "acked"},
                {"event_id": "e2", "status": "already_acked"},
            ],
            "ack_seq": 15,
        })
        summary = self.make_consumer(
            client, lambda batch: None).run_once()
        self.assertEqual(summary["acked"], 2)
        self.assertEqual(summary["ack_seq"], 15)
        self.assertEqual(len(client.ack_calls), 3)
        self.assertEqual(client.ack_calls[0], client.ack_calls[1])
        self.assertEqual(client.ack_calls[1], client.ack_calls[2])

        exhausted = ScriptedDurableClient([lease_response(deliveries)])
        exhausted.ack_errors.extend([URLError("drop")] * 3)
        with self.assertRaises(URLError):
            self.make_consumer(exhausted, lambda batch: None).run_once()
        self.assertEqual(len(exhausted.ack_calls), 3)

        nontransient = ScriptedDurableClient([lease_response(deliveries)])
        nontransient.ack_errors.append(
            MessagingError(400, "invalid_request"))
        with self.assertRaises(MessagingError):
            self.make_consumer(nontransient, lambda batch: None).run_once()
        self.assertEqual(len(nontransient.ack_calls), 1)

    def test_graceful_stop_wakes_poll_wait_immediately(self):
        client = ScriptedDurableClient()
        consumer = self.make_consumer(
            client, lambda batch: None, poll_interval=60.0)
        thread = threading.Thread(target=consumer.run_forever, daemon=True)
        thread.start()
        self.assertTrue(client.lease_event.wait(timeout=2.0))
        consumer.stop()
        thread.join(timeout=2.0)
        self.assertFalse(thread.is_alive(), "stop() did not wake poll wait")
        self.assertEqual(client.lease_calls, 1)

    def test_run_forever_on_error_continues_until_stopped(self):
        client = ScriptedDurableClient([
            URLError("transient"),
            lease_response([]),
        ])
        errors = []
        consumer = self.make_consumer(
            client, lambda batch: None, poll_interval=0.0,
            on_error=errors.append)
        original_lease = client.lease_deliveries

        def hook(token, sub_id, limit=None, visibility_ms=None):
            result = original_lease(
                token, sub_id, limit=limit, visibility_ms=visibility_ms)
            if client.lease_calls == 2:
                consumer.stop()
            return result

        client.lease_deliveries = hook
        consumer.run_forever()
        self.assertEqual(len(errors), 1)
        self.assertEqual(client.lease_calls, 2)

    def test_run_forever_continues_immediately_when_leased_or_has_more(self):
        delivery = durable_delivery("e1", "lease-e1")
        client = ScriptedDurableClient([
            lease_response([delivery], has_more=True),
            lease_response([]),
        ])
        consumer = self.make_consumer(
            client, lambda batch: None, poll_interval=60.0)
        original_lease = client.lease_deliveries

        def hook(token, sub_id, limit=None, visibility_ms=None):
            result = original_lease(
                token, sub_id, limit=limit, visibility_ms=visibility_ms)
            if client.lease_calls == 2:
                consumer.stop()
            return result

        client.lease_deliveries = hook
        thread = threading.Thread(target=consumer.run_forever, daemon=True)
        thread.start()
        thread.join(timeout=2.0)
        self.assertFalse(thread.is_alive(),
                         "leased/has_more batch waited instead of continuing")
        self.assertEqual(client.lease_calls, 2)


class ScriptedSubscriptionHTTPServer:
    """In-process stdlib HTTP server with Event-synchronized handler calls."""

    def __init__(self, handler):
        self.handler = handler
        self.requests = []
        self._lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                return

            def _serve(self):
                length = int(self.headers.get("Content-Length", "0") or "0")
                raw = self.rfile.read(length) if length else b""
                body = json.loads(raw.decode("utf-8")) if raw else None
                record = {
                    "method": self.command,
                    "path": self.path,
                    "authorization": self.headers.get("Authorization"),
                    "body": body,
                    "raw_body": raw,
                }
                with outer._lock:
                    outer.requests.append(record)
                status, payload = outer.handler(record)
                encoded = (b"" if payload is None
                           else json.dumps(payload).encode("utf-8"))
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                if encoded:
                    self.wfile.write(encoded)

            do_GET = _serve
            do_POST = _serve

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self.base = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            name="mock-subscription-http",
            daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)
        return False


class DurableConsumerHTTPServerTest(unittest.TestCase):
    def test_in_process_http_server_heartbeat_then_ack(self):
        delivery = durable_delivery()
        extend_seen = threading.Event()
        ack_seen = threading.Event()

        def handler(record):
            path = record["path"]
            if path.endswith("/lease"):
                return 200, {
                    "deliveries": [delivery],
                    "scan_seq": 5,
                    "ack_seq": 4,
                    "last_event_seq": 5,
                    "has_more": False,
                }
            if path.endswith("/extend"):
                extend_seen.set()
                return 200, {
                    "event_id": DURABLE_EVENT_ID,
                    "leased_until": "2026-12-15T05:01:00.000000Z",
                }
            if path.endswith("/ack"):
                ack_seen.set()
                return 200, {
                    "results": [{
                        "event_id": DURABLE_EVENT_ID,
                        "status": "acked",
                    }],
                    "ack_seq": 5,
                }
            return 404, {"error": "unavailable"}

        with ScriptedSubscriptionHTTPServer(handler) as server:
            client = Client(server.base, lambda: "unused-provider-token")
            token_lock = threading.Lock()
            token_calls = []

            def token_provider():
                with token_lock:
                    tok = f"agent-token-{len(token_calls) + 1}"
                    token_calls.append(tok)
                    return tok

            def on_batch(deliveries):
                self.assertEqual(
                    [d["event_id"] for d in deliveries], [DURABLE_EVENT_ID])
                self.assertTrue(
                    extend_seen.wait(timeout=2.0),
                    "heartbeat extend request did not reach server")
                # Mutating the list passed to on_batch must not affect heartbeat or ACK.
                deliveries.clear()
                return None

            consumer = DurableConsumer(
                client, SUBSCRIPTION_ID, token_provider, on_batch,
                heartbeat_interval=0.01, visibility_ms=40000,
                ack_retry_delay=0)
            summary = consumer.run_once()
            self.assertTrue(ack_seen.is_set())
            self.assertEqual(summary, {
                "leased": 1,
                "acked": 1,
                "nacked": 0,
                "lease_lost": 0,
                "unknown": 0,
                "has_more": False,
                "ack_seq": 5,
            })
            self.assertGreaterEqual(len(token_calls), 3)
            paths = [request["path"] for request in server.requests]
            self.assertEqual(
                paths[0],
                f"/v1/subscriptions/{SUBSCRIPTION_ID}/lease")
            self.assertEqual(
                paths[-1],
                f"/v1/subscriptions/{SUBSCRIPTION_ID}/ack")
            self.assertTrue(
                any(path.endswith("/extend") for path in paths[1:-1]))
            # Every outbound request received a freshly provisioned token.
            self.assertEqual(server.requests[0]["authorization"], "Bearer agent-token-1")
            self.assertNotEqual(
                server.requests[1]["authorization"],
                server.requests[0]["authorization"])
            self.assertNotEqual(
                server.requests[-1]["authorization"],
                server.requests[0]["authorization"])
            self.assertEqual(
                server.requests[0]["body"],
                {"limit": 10, "visibility_ms": 40000})
            self.assertEqual(
                server.requests[-1]["body"],
                {"items": [{
                    "event_id": DURABLE_EVENT_ID,
                    "lease_token": DURABLE_LEASE_TOKEN,
                }]})

    def test_unknown_or_duplicate_dispositions_fail_closed_and_nack_all(self):
        deliveries = [
            durable_delivery("e1", "lease-e1"),
            durable_delivery("e2", "lease-e2"),
        ]
        for bad_return in [
            {"e1_typo": "retry"},
            [{"event_id": "e1", "action": "ack"}, {"event_id": "e1", "action": "retry"}],
            [("e1", "ack"), ("e_unknown", "retry")],
        ]:
            client = ScriptedDurableClient([lease_response(deliveries)])
            with self.assertRaises(ValueError):
                DurableConsumer(
                    client, SUBSCRIPTION_ID, lambda: "agent-token",
                    lambda _b, ret=bad_return: ret, ack_retry_delay=0
                ).run_once()
            self.assertEqual(client.ack_calls, [])
            self.assertEqual(
                [c["event_id"] for c in client.nack_calls], ["e1", "e2"])

    def test_dedupe_deliveries_empty_and_invalid_event_id(self):
        self.assertEqual(dedupe_deliveries([], lambda _id: False), ([], []))
        for bad in ({}, {"event_id": None}, {"event_id": ""}, {"event_id": 123}):
            with self.assertRaises(ValueError):
                dedupe_deliveries([bad], lambda _id: False)

    def test_partial_lease_lost_counted_in_summary_and_heartbeat_drops_lost(self):
        deliveries = [
            durable_delivery("e1", "lease-e1"),
            durable_delivery("e2", "lease-e2"),
        ]
        client = ScriptedDurableClient([lease_response(deliveries)])
        client.ack_responses.append({
            "results": [
                {"event_id": "e1", "status": "acked"},
                {"event_id": "e2", "status": "lease_lost"},
            ],
            "ack_seq": 9,
        })
        summary = DurableConsumer(
            client, SUBSCRIPTION_ID, lambda: "agent-token",
            lambda _b: None, ack_retry_delay=0
        ).run_once()
        self.assertEqual(summary["acked"], 1)
        self.assertEqual(summary["lease_lost"], 1)

        # Heartbeat drops a delivery after LeaseLostError instead of hammering 409.
        extend_attempts = []
        done = threading.Event()

        class DropOnLostClient:
            def extend_delivery(self, token, sub_id, event_id, lease_token, visibility_ms=None):
                extend_attempts.append(event_id)
                if len(extend_attempts) >= 2:
                    done.set()
                raise LeaseLostError(409, "lease_lost")

        consumer = DurableConsumer(
            DropOnLostClient(), SUBSCRIPTION_ID, lambda: "tok", lambda _b: None,
            heartbeat_interval=0.005)
        stop = threading.Event()
        thread = threading.Thread(
            target=consumer._heartbeat_loop,
            args=((("e1", "t1"), ("e2", "t2")), stop))
        thread.start()
        self.assertTrue(done.wait(timeout=2.0))
        thread.join(timeout=2.0)
        self.assertFalse(thread.is_alive())
        self.assertEqual(extend_attempts, ["e1", "e2"])

    def test_in_process_http_server_cursor_expired_fails_closed(self):
        def handler(record):
            return 410, {"error": "cursor_expired"}

        with ScriptedSubscriptionHTTPServer(handler) as server:
            client = Client(server.base, lambda: "unused-provider-token")
            errors = []
            consumer = DurableConsumer(
                client, SUBSCRIPTION_ID, lambda: "agent-token",
                lambda batch: self.fail("on_batch must not run"),
                on_error=errors.append)
            with self.assertRaises(CursorExpiredError) as raised:
                consumer.run_forever()
            self.assertEqual(
                (raised.exception.status, raised.exception.code),
                (410, "cursor_expired"))
            self.assertEqual(errors, [])
            self.assertEqual(len(server.requests), 1)
            self.assertEqual(
                server.requests[0]["path"],
                f"/v1/subscriptions/{SUBSCRIPTION_ID}/lease")


class PythonPackagingTest(unittest.TestCase):
    @unittest.skipIf(tomllib is None, "tomllib requires Python 3.11+")
    def test_pyproject_zero_dependencies_and_module(self):
        with (ROOT / "sdk" / "python" / "pyproject.toml").open("rb") as handle:
            config = tomllib.load(handle)
        project = config["project"]
        self.assertEqual(project["name"], "campusly-messaging-sdk")
        self.assertEqual(project["version"], "0.1.0")
        self.assertEqual(
            project["description"],
            "Zero-dependency synchronous Python SDK for Campusly Messaging")
        self.assertEqual(project["requires-python"], ">=3.10")
        self.assertEqual(project["dependencies"], [])
        self.assertEqual(
            config["build-system"]["build-backend"], "setuptools.build_meta")
        self.assertEqual(
            config["tool"]["setuptools"]["py-modules"], ["messaging"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
