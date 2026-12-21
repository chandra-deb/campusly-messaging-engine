"""Shared /v1 compatibility fixture conformance tests (Python reference SDK).

Validates the fixture corpus under tests/fixtures/v1 and executes every entity
tagged "python" against the real, unmodified sdk/python/messaging.py using
deterministic fake HTTP/WebSocket transports and barrier-based synchronization
(zero sleep calls).
"""
import collections
import copy
import io
import json
import re
import sys
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock
from urllib.error import HTTPError
from urllib.parse import parse_qsl, quote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "v1"
sys.path.insert(0, str(ROOT / "sdk" / "python"))

import messaging  # noqa: E402
from messaging import (  # noqa: E402
    Client,
    CursorExpiredError,
    LeaseLostError,
    LiveSubscription,
    MessagingError,
    NotQuarantinedError,
    RoomSyncer,
    SyncGapError,
    WebSocketClosed,
    WebSocketConnection,
    WebSocketError,
)

CONV = "11111111-1111-4111-8111-111111111111"
TS0 = "2026-12-15T05:00:00.000000Z"
UUID_LOWER_RE = re.compile(r"^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
CREATED_AT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")
SUB_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")

BASE_OPERATIONS = [
    "provisionConversation",
    "listConversations",
    "discoverConversations",
    "joinOpenGroup",
    "leaveGroup",
    "deleteGroup",
    "listMembers",
    "addMember",
    "removeMember",
    "setMemberRole",
    "markRead",
    "sendMessage",
    "getHistory",
    "redactMessage",
    "createInvitation",
    "listRoomInvitations",
    "revokeInvitation",
    "listIncomingInvitations",
    "acceptInvitation",
    "declineInvitation",
]

SUBSCRIPTION_OPERATIONS = [
    "createSubscription",
    "listSubscriptions",
    "getSubscription",
    "deleteSubscription",
    "leaseDeliveries",
    "ackDeliveries",
    "nackDelivery",
    "extendDelivery",
    "listQuarantine",
    "requeueDelivery",
    "resetSubscription",
]

EXPECTED_OPERATIONS = BASE_OPERATIONS + SUBSCRIPTION_OPERATIONS

EXPECTED_FILES = [
    "http/operations.json",
    "http/errors.json",
    "http/subscriptions.json",
    "http/auth_retry.json",
    "json/integers.json",
    "json/metadata.json",
    "json/text.json",
    "json/timestamps.json",
    "ws/frames.json",
    "ws/close_codes.json",
    "sync/basic_catchup.json",
    "sync/sender_ack_and_dedup.json",
    "sync/redaction_and_healing.json",
    "sync/cold_reload_and_cursor_ahead.json",
    "sync/reconnect_and_auth.json",
]

VALID_SDKS = {"python", "ts"}
ERROR_CODES = {
    "invalid_request", "invalid_credential", "scope_denied", "forbidden",
    "unavailable", "method_not_allowed", "key_conflict", "last_manager",
    "already_member", "invite_pending", "invite_accepted",
    "recall_window_expired", "reply_target_not_found", "mention_not_member",
    "storage_unavailable", "lease_lost", "not_quarantined", "cursor_expired",
}
EXPECTED_ERROR_TYPES = {
    "lease_lost": LeaseLostError,
    "not_quarantined": NotQuarantinedError,
    "cursor_expired": CursorExpiredError,
}
EMPTY_BODY_OPS = {
    "joinOpenGroup", "leaveGroup", "deleteGroup", "redactMessage",
    "revokeInvitation", "acceptInvitation", "declineInvitation",
    "deleteSubscription", "requeueDelivery",
}
PAGINATED_OPS = {
    "listConversations", "discoverConversations", "listMembers",
    "listRoomInvitations", "listIncomingInvitations", "getHistory",
    "getHistoryMessages",
}
ARGS_ALLOWED = {
    "provisionConversation": {"kind", "members", "visibility", "admission", "client_key"},
    "listConversations": {"limit", "cursor", "kind"},
    "discoverConversations": {"limit", "cursor", "admission"},
    "joinOpenGroup": {"conversation_id"},
    "leaveGroup": {"conversation_id"},
    "deleteGroup": {"conversation_id"},
    "listMembers": {"conversation_id", "limit", "cursor"},
    "addMember": {"conversation_id", "kind", "sub", "role"},
    "removeMember": {"conversation_id", "kind", "sub"},
    "setMemberRole": {"conversation_id", "kind", "sub", "role"},
    "markRead": {"conversation_id", "seq"},
    "sendMessage": {"conversation_id", "client_key", "text", "reply_to_seq",
                    "mentions", "metadata"},
    "getHistory": {"conversation_id", "after", "before", "limit"},
    "getHistoryMessages": {"conversation_id", "after", "limit"},
    "redactMessage": {"conversation_id", "seq"},
    "createInvitation": {"conversation_id", "kind", "sub", "ttl_seconds"},
    "listRoomInvitations": {"conversation_id", "limit", "cursor"},
    "revokeInvitation": {"conversation_id", "invite_id"},
    "listIncomingInvitations": {"limit", "cursor"},
    "acceptInvitation": {"invite_id"},
    "declineInvitation": {"invite_id"},
    "createSubscription": {"token", "name", "scope_kind", "event_types",
                           "start_mode", "max_attempts", "default_visibility_ms"},
    "listSubscriptions": {"token"},
    "getSubscription": {"token", "sub_id"},
    "deleteSubscription": {"token", "sub_id"},
    "leaseDeliveries": {"token", "sub_id", "limit", "visibility_ms"},
    "ackDeliveries": {"token", "sub_id", "items"},
    "nackDelivery": {"token", "sub_id", "event_id", "lease_token", "action",
                     "retry_after_ms", "error_code"},
    "extendDelivery": {"token", "sub_id", "event_id", "lease_token",
                       "visibility_ms"},
    "listQuarantine": {"token", "sub_id", "limit", "cursor"},
    "requeueDelivery": {"token", "sub_id", "event_id"},
    "resetSubscription": {"token", "sub_id", "start_mode"},
}
METHOD_BY_OPERATION = {
    "provisionConversation": "POST",
    "listConversations": "GET",
    "discoverConversations": "GET",
    "joinOpenGroup": "POST",
    "leaveGroup": "POST",
    "deleteGroup": "POST",
    "listMembers": "GET",
    "addMember": "POST",
    "removeMember": "POST",
    "setMemberRole": "POST",
    "markRead": "POST",
    "sendMessage": "POST",
    "getHistory": "GET",
    "getHistoryMessages": "GET",
    "redactMessage": "POST",
    "createInvitation": "POST",
    "listRoomInvitations": "GET",
    "revokeInvitation": "POST",
    "listIncomingInvitations": "GET",
    "acceptInvitation": "POST",
    "declineInvitation": "POST",
    "createSubscription": "POST",
    "listSubscriptions": "GET",
    "getSubscription": "GET",
    "deleteSubscription": "POST",
    "leaseDeliveries": "POST",
    "ackDeliveries": "POST",
    "nackDelivery": "POST",
    "extendDelivery": "POST",
    "listQuarantine": "GET",
    "requeueDelivery": "POST",
    "resetSubscription": "POST",
}
SYNC_STEP_OPS = {
    "start", "ws_open", "ws_ready", "ws_hint", "ws_close",
    "server_add_message", "server_redact", "server_set_http_error",
    "server_clear_http_error", "server_reset_last_seq", "sender_ack",
    "advance_ms", "settle", "stop",
}
CLOSE_PAIRS = [
    (1000, True), (1001, True), (1002, True), (1006, True), (1006, False),
    (1011, True), (1012, True), (4401, True), (4401, False), (4403, True),
    (4403, False), (4408, True), (4408, False), (4409, True), (4429, True),
    (4429, False), (4503, True), (4503, False),
]

_JSON_CACHE = {}


def load_json(rel):
    if rel not in _JSON_CACHE:
        _JSON_CACHE[rel] = json.loads((FIXTURES / rel).read_text(encoding="utf-8"))
    return _JSON_CACHE[rel]


def compact(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def fixture_entities():
    """Yield (file, id, sdks) for every fixture entity in the corpus."""
    for rel in EXPECTED_FILES:
        data = load_json(rel)
        if rel == "ws/frames.json":
            for section in ("auth_vectors", "ready_vectors", "hint_vectors"):
                for vector in data[section]:
                    yield rel, vector["id"], vector["sdks"]
            continue
        entries = data["traces"] if rel.startswith("sync/") else data["vectors"]
        for vector in entries:
            yield rel, vector["id"], vector["sdks"]


def _strip_yaml_comment(line):
    in_single = False
    in_double = False
    escaped = False
    for index, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_double:
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if index == 0 or line[index - 1].isspace():
                return line[:index]
    return line


def _unquote_yaml_scalar(token):
    token = token.strip()
    if len(token) >= 2 and token[0] == token[-1] and token[0] in ("'", '"'):
        return token[1:-1]
    return token


_HTTP_METHODS = frozenset(("get", "post", "put", "patch", "delete", "head", "options", "trace"))


def parse_openapi_v1_operation_ids():
    text = (ROOT / "api" / "openapi.yaml").read_text(encoding="utf-8")
    operations = []
    seen = set()
    in_paths = False
    current_path = None
    current_method = None
    current_method_op = None

    def flush_method():
        nonlocal current_method, current_method_op
        if current_path and current_path.startswith("/v1/") and current_method is not None:
            if current_method_op is None:
                raise AssertionError(
                    f"OpenAPI /v1 operation missing operationId: {current_method.upper()} {current_path}")
            if current_method_op in seen:
                raise AssertionError(f"Duplicate OpenAPI operationId: {current_method_op}")
            seen.add(current_method_op)
            operations.append(current_method_op)
        current_method = None
        current_method_op = None

    for raw_line in text.splitlines():
        line = _strip_yaml_comment(raw_line).rstrip()
        if not line.strip():
            continue
        indent = len(line) - len(line.lstrip(" "))
        stripped = line.strip()
        if indent == 0:
            if in_paths:
                flush_method()
            in_paths = stripped == "paths:"
            current_path = None
            continue
        if not in_paths:
            continue
        if indent == 2:
            flush_method()
            match = re.match(r'^((?:"[^"]+"|\'[^\']+\'|/\S*))\s*:\s*(.*)$', stripped)
            if not match:
                raise AssertionError(f"Unrecognized OpenAPI path entry: {raw_line!r}")
            current_path = _unquote_yaml_scalar(match.group(1))
            rest = match.group(2).strip()
            if rest and current_path.startswith("/v1/"):
                raise AssertionError(f"Unsupported inline path mapping for {current_path}: {raw_line!r}")
            continue
        if indent == 4 and current_path is not None:
            flush_method()
            match = re.match(r"^([A-Za-z0-9_-]+)\s*:\s*(.*)$", stripped)
            if not match:
                raise AssertionError(f"Unrecognized OpenAPI path item entry under {current_path}: {raw_line!r}")
            key = match.group(1).lower()
            rest = match.group(2).strip()
            if key in _HTTP_METHODS:
                current_method = key
                if rest:
                    flow_op = re.search(r'\boperationId\s*:\s*("[^"]+"|\'[^\']+\'|[^,\s}]+)', rest)
                    if not flow_op:
                        raise AssertionError(
                            f"Flow-style OpenAPI method without operationId: {key.upper()} {current_path}")
                    current_method_op = _unquote_yaml_scalar(flow_op.group(1))
            continue
        if indent == 6 and current_path and current_path.startswith("/v1/") and current_method is not None:
            op_match = re.match(r'^operationId\s*:\s*("[^"]+"|\'[^\']+\'|\S+)\s*$', stripped)
            if op_match:
                if current_method_op is not None:
                    raise AssertionError(
                        f"Duplicate operationId on {current_method.upper()} {current_path}")
                current_method_op = _unquote_yaml_scalar(op_match.group(1))

    flush_method()
    return set(operations)


# ---------------------------------------------------------------------------
# Fake HTTP / WebSocket primitives for HTTP, JSON and WS fixtures
# ---------------------------------------------------------------------------

class FakeReply:
    def __init__(self, status, body=b""):
        self.status = status
        self._body = body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def make_http_error(url, status, body):
    return HTTPError(url, status, "error", {"Content-Type": "application/json"},
                     io.BytesIO(body))


class QueuedHTTP:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def open(self, request, timeout=None):
        self.calls.append(request)
        if not self.responses:
            raise AssertionError("unexpected extra HTTP request")
        kind, value = self.responses.pop(0)
        if kind == "error":
            raise value
        return FakeReply(*value)

    @classmethod
    def reply(cls, status, body_text):
        return cls([("reply", (status, body_text.encode("utf-8")))])

    @classmethod
    def error(cls, status, body_text):
        body = body_text.encode("utf-8")
        return cls([("error", make_http_error("http://fixture.test", status, body))])


def make_client(handler):
    client = Client("http://fixture.test", lambda: "fixture-token")
    client.http = handler
    return client


def header_value(request, name):
    for key, value in request.header_items():
        if key.lower() == name.lower():
            return value
    return None


def call_operation(client, operation, args):
    if operation == "provisionConversation":
        kwargs = {key: args[key] for key in ("visibility", "admission", "client_key")
                  if key in args}
        return client.provision(args["kind"], args["members"], **kwargs)
    if operation == "listConversations":
        return client.list_conversations(
            **{key: args[key] for key in ("limit", "cursor", "kind") if key in args})
    if operation == "discoverConversations":
        return client.discover(
            **{key: args[key] for key in ("limit", "cursor", "admission") if key in args})
    if operation == "joinOpenGroup":
        return client.join(args["conversation_id"])
    if operation == "leaveGroup":
        return client.leave(args["conversation_id"])
    if operation == "deleteGroup":
        return client.delete_group(args["conversation_id"])
    if operation == "listMembers":
        return client.list_members(
            args["conversation_id"],
            **{key: args[key] for key in ("limit", "cursor") if key in args})
    if operation == "addMember":
        kwargs = {"kind": args["kind"], "sub": args["sub"]}
        if "role" in args:
            kwargs["role"] = args["role"]
        return client.add_member(args["conversation_id"], **kwargs)
    if operation == "removeMember":
        return client.remove_member(args["conversation_id"], kind=args["kind"],
                                    sub=args["sub"])
    if operation == "setMemberRole":
        return client.set_member_role(args["conversation_id"], kind=args["kind"],
                                      sub=args["sub"], role=args["role"])
    if operation == "markRead":
        return client.mark_read(args["conversation_id"], args["seq"])
    if operation == "sendMessage":
        kwargs = {key: args[key] for key in ("reply_to_seq", "mentions", "metadata")
                  if key in args}
        return client.send(args["conversation_id"], args["client_key"], args["text"],
                           **kwargs)
    if operation == "getHistory":
        return client.history_page(
            args["conversation_id"],
            **{key: args[key] for key in ("after", "before", "limit") if key in args})
    if operation == "getHistoryMessages":
        return client.history(
            args["conversation_id"],
            **{key: args[key] for key in ("after", "limit") if key in args})
    if operation == "redactMessage":
        return client.redact_message(args["conversation_id"], args["seq"])
    if operation == "createInvitation":
        kwargs = {"kind": args["kind"], "sub": args["sub"]}
        if "ttl_seconds" in args:
            kwargs["ttl_seconds"] = args["ttl_seconds"]
        return client.create_invitation(args["conversation_id"], **kwargs)
    if operation == "listRoomInvitations":
        return client.list_room_invitations(
            args["conversation_id"],
            **{key: args[key] for key in ("limit", "cursor") if key in args})
    if operation == "revokeInvitation":
        return client.revoke_invitation(args["conversation_id"], args["invite_id"])
    if operation == "listIncomingInvitations":
        return client.list_invitations(
            **{key: args[key] for key in ("limit", "cursor") if key in args})
    if operation == "acceptInvitation":
        return client.accept_invitation(args["invite_id"])
    if operation == "declineInvitation":
        return client.decline_invitation(args["invite_id"])
    if operation == "createSubscription":
        return client.create_subscription(
            args["token"],
            **{key: args[key] for key in (
                "name", "scope_kind", "event_types", "start_mode",
                "max_attempts", "default_visibility_ms") if key in args})
    if operation == "listSubscriptions":
        return client.list_subscriptions(args["token"])
    if operation == "getSubscription":
        return client.get_subscription(args["token"], args["sub_id"])
    if operation == "deleteSubscription":
        return client.delete_subscription(args["token"], args["sub_id"])
    if operation == "leaseDeliveries":
        return client.lease_deliveries(
            args["token"], args["sub_id"],
            **{key: args[key] for key in ("limit", "visibility_ms") if key in args})
    if operation == "ackDeliveries":
        return client.ack_deliveries(args["token"], args["sub_id"], args["items"])
    if operation == "nackDelivery":
        return client.nack_delivery(
            args["token"], args["sub_id"], args["event_id"], args["lease_token"],
            **{key: args[key] for key in (
                "action", "retry_after_ms", "error_code") if key in args})
    if operation == "extendDelivery":
        return client.extend_delivery(
            args["token"], args["sub_id"], args["event_id"], args["lease_token"],
            **{key: args[key] for key in ("visibility_ms",) if key in args})
    if operation == "listQuarantine":
        return client.list_quarantine(
            args["token"], args["sub_id"],
            **{key: args[key] for key in ("limit", "cursor") if key in args})
    if operation == "requeueDelivery":
        return client.requeue_delivery(
            args["token"], args["sub_id"], args["event_id"])
    if operation == "resetSubscription":
        return client.reset_subscription(
            args["token"], args["sub_id"], args["start_mode"])
    raise AssertionError(f"unknown operation {operation}")


class FakeRawWS:
    def __init__(self, frame_text):
        self.frame_text = frame_text
        self.sent = []
        self.closed = False

    def recv_text(self, timeout=None):
        if self.frame_text is None:
            raise AssertionError("unexpected extra recv_text")
        text = self.frame_text
        self.frame_text = None
        return text

    def send_text(self, text):
        self.sent.append(text)

    def close(self, code=1000, reason=""):
        self.closed = True


class ScriptedWSConnection:
    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []
        self.closed = False

    def send_text(self, text):
        self.sent.append(text)

    def recv_text(self, timeout=None):
        if not self.frames:
            raise AssertionError("unexpected extra recv_text")
        return self.frames.pop(0)

    def close(self, code=1000, reason=""):
        self.closed = True


# ---------------------------------------------------------------------------
# Reference metadata / text helpers (mirror Go metadata.go and pure-JS rules)
# ---------------------------------------------------------------------------

MAX_METADATA_DEPTH = 6
MAX_METADATA_KEYS = 64
MAX_METADATA_KEY_BYTES = 64
MAX_METADATA_ARRAY = 64
MAX_METADATA_NODES = 128
MAX_METADATA_BYTES = 4096
MAX_SAFE_INTEGER = (1 << 53) - 1
INTEGER_RE = re.compile(r"^-?(0|[1-9][0-9]*)$")
HEX = "0123456789abcdef"


class InvalidMetadata(Exception):
    pass


def _valid_unicode_escapes(raw_bytes):
    def escape(index):
        if (index + 6 > len(raw_bytes) or raw_bytes[index] != 0x5C
                or raw_bytes[index + 1] != 0x75):
            return None
        try:
            return int(raw_bytes[index + 2:index + 6].decode("ascii"), 16)
        except (ValueError, UnicodeDecodeError):
            return None

    index = 0
    length = len(raw_bytes)
    while index < length:
        if raw_bytes[index] != 0x5C:
            index += 1
            continue
        unit = escape(index)
        if unit is None:
            index += 2
            continue
        if unit == 0 or 0xDC00 <= unit <= 0xDFFF:
            return False
        if 0xD800 <= unit <= 0xDBFF:
            low = escape(index + 6)
            if low is None or not 0xDC00 <= low <= 0xDFFF:
                return False
            index += 12
            continue
        index += 6
    return True


def _append_canonical_string(out, value):
    out.append(0x22)
    for byte in value.encode("utf-8"):
        if byte in (0x22, 0x5C):
            out.extend((0x5C, byte))
        elif byte == 0x08:
            out.extend(b"\\b")
        elif byte == 0x0C:
            out.extend(b"\\f")
        elif byte == 0x0A:
            out.extend(b"\\n")
        elif byte == 0x0D:
            out.extend(b"\\r")
        elif byte == 0x09:
            out.extend(b"\\t")
        elif byte < 0x20:
            out.extend(b"\\u00")
            out.append(ord(HEX[byte >> 4]))
            out.append(ord(HEX[byte & 0x0F]))
        else:
            out.append(byte)
    out.append(0x22)


def _append_canonical_json(out, value):
    if isinstance(value, dict):
        out.append(0x7B)
        keys = sorted(value.keys(), key=lambda key: key.encode("utf-8"))
        for index, key in enumerate(keys):
            if index:
                out.append(0x2C)
            _append_canonical_string(out, key)
            out.append(0x3A)
            _append_canonical_json(out, value[key])
        out.append(0x7D)
    elif isinstance(value, list):
        out.append(0x5B)
        for index, element in enumerate(value):
            if index:
                out.append(0x2C)
            _append_canonical_json(out, element)
        out.append(0x5D)
    elif isinstance(value, str):
        _append_canonical_string(out, value)
    elif isinstance(value, bool):
        out.extend(b"true" if value else b"false")
    elif isinstance(value, int):
        out.extend(str(value).encode("ascii"))
    elif value is None:
        out.extend(b"null")
    else:
        raise InvalidMetadata()


def reference_canonicalize_metadata(raw):
    if not raw:
        return None
    try:
        raw_bytes = raw.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise InvalidMetadata() from exc
    if b"\x00" in raw_bytes or not _valid_unicode_escapes(raw_bytes):
        raise InvalidMetadata()

    def parse_int(token):
        if not INTEGER_RE.match(token):
            raise InvalidMetadata()
        number = int(token)
        if number < -MAX_SAFE_INTEGER or number > MAX_SAFE_INTEGER:
            raise InvalidMetadata()
        return number

    def reject_number(token):
        raise InvalidMetadata()

    def object_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise InvalidMetadata()
            result[key] = value
        return result

    try:
        value = json.loads(raw, parse_int=parse_int, parse_float=reject_number,
                           parse_constant=reject_number,
                           object_pairs_hook=object_pairs)
    except InvalidMetadata:
        raise
    except (ValueError, TypeError) as exc:
        raise InvalidMetadata() from exc
    if not isinstance(value, dict):
        raise InvalidMetadata()

    counts = {"keys": 0, "nodes": 0}

    def walk(node, depth):
        counts["nodes"] += 1
        if counts["nodes"] > MAX_METADATA_NODES:
            raise InvalidMetadata()
        if isinstance(node, dict):
            depth += 1
            if depth > MAX_METADATA_DEPTH:
                raise InvalidMetadata()
            for key, child in node.items():
                if (not isinstance(key, str) or key == ""
                        or len(key.encode("utf-8")) > MAX_METADATA_KEY_BYTES):
                    raise InvalidMetadata()
                counts["keys"] += 1
                if counts["keys"] > MAX_METADATA_KEYS:
                    raise InvalidMetadata()
                walk(child, depth)
        elif isinstance(node, list):
            depth += 1
            if depth > MAX_METADATA_DEPTH:
                raise InvalidMetadata()
            if len(node) > MAX_METADATA_ARRAY:
                raise InvalidMetadata()
            for child in node:
                walk(child, depth)

    walk(value, 0)
    out = bytearray()
    _append_canonical_json(out, value)
    if len(out) > MAX_METADATA_BYTES:
        raise InvalidMetadata()
    return bytes(out)


def _units_from_text(text):
    encoded = text.encode("utf-16-le")
    return [int.from_bytes(encoded[i:i + 2], "little")
            for i in range(0, len(encoded), 2)]


def reference_utf8_bytes(units):
    total = 0
    index = 0
    while index < len(units):
        unit = units[index]
        if (0xD800 <= unit <= 0xDBFF and index + 1 < len(units)
                and 0xDC00 <= units[index + 1] <= 0xDFFF):
            total += 4
            index += 2
            continue
        if 0xD800 <= unit <= 0xDFFF:
            total += 3
        elif unit < 0x80:
            total += 1
        elif unit < 0x800:
            total += 2
        else:
            total += 3
        index += 1
    return total


WHITESPACE_UNITS = {
    0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x20, 0x85, 0xA0,
    0x1680, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005,
    0x2006, 0x2007, 0x2008, 0x2009, 0x200A, 0x2028, 0x2029,
    0x202F, 0x205F, 0x3000,
}


def reference_valid_message_text(units):
    if not units:
        return False
    if any(unit == 0 for unit in units):
        return False
    if all(unit in WHITESPACE_UNITS for unit in units):
        return False
    return 1 <= reference_utf8_bytes(units) <= 8192


# ---------------------------------------------------------------------------
# Manifest, coverage, gap report, and fixture schema validation
# ---------------------------------------------------------------------------

ACTUAL_EXECUTED_IDS = set()


class ManifestAndCoverageTest(unittest.TestCase):
    def test_00_gap_report_tags_are_partitioned(self):
        python_ids = []
        skipped = []
        for _, entity_id, sdks in fixture_entities():
            if "python" in sdks:
                python_ids.append(entity_id)
            else:
                skipped.append(entity_id)
        self.assertGreater(len(python_ids), 0)
        self.assertGreater(len(skipped), 0)
        self.assertEqual(len(python_ids) + len(skipped),
                         len(list(fixture_entities())))

    def test_manifest_integrity_and_all_files_present(self):
        manifest = load_json("manifest.json")
        self.assertEqual(manifest["format"], 1)
        self.assertEqual(manifest["schema_version"], 6)
        self.assertEqual(manifest["operations"], EXPECTED_OPERATIONS)
        self.assertEqual(manifest["files"], EXPECTED_FILES)
        actual_json = {
            str(path.relative_to(FIXTURES))
            for path in FIXTURES.rglob("*.json")
        }
        self.assertEqual(actual_json, set(EXPECTED_FILES) | {"manifest.json"})
        for rel in EXPECTED_FILES:
            self.assertTrue((FIXTURES / rel).is_file(), rel)
        readme = (FIXTURES / "README.md").read_text(encoding="utf-8")
        for term in ("body_text", "sdks", "OpenAPI", "gap report",
                     "operations.json"):
            self.assertIn(term, readme)

    def test_all_sdks_tags_known_and_ids_unique(self):
        seen_ids = set()
        for rel, entity_id, sdks in fixture_entities():
            self.assertIsInstance(entity_id, str, rel)
            self.assertTrue(entity_id, rel)
            self.assertNotIn(entity_id, seen_ids, f"duplicate id {entity_id} in {rel}")
            seen_ids.add(entity_id)
            self.assertIsInstance(sdks, list, f"{rel}:{entity_id}")
            self.assertTrue(sdks, f"{rel}:{entity_id}")
            self.assertTrue(set(sdks) <= VALID_SDKS,
                            f"unknown sdks tag in {rel}:{entity_id}: {sdks}")
            self.assertEqual(len(sdks), len(set(sdks)),
                             f"duplicate sdks tag in {rel}:{entity_id}")

    def test_openapi_31_operation_coverage_gate(self):
        openapi_ops = parse_openapi_v1_operation_ids()
        manifest = load_json("manifest.json")
        self.assertEqual(len(openapi_ops), 31)
        self.assertEqual(set(manifest["operations"]), openapi_ops)
        covered = set()
        for rel in ("http/operations.json", "http/subscriptions.json"):
            for vector in load_json(rel)["vectors"]:
                operation = vector.get("openapi_operation", vector["operation"])
                self.assertIn(operation, openapi_ops,
                              f"vector {vector['id']} maps to unknown {operation}")
                covered.add(operation)
        self.assertEqual(covered, openapi_ops)
        self.assertEqual(len(manifest["operations"]), 31)

    def test_operations_schema_and_locked_semantics(self):
        vectors = load_json("http/operations.json")["vectors"]
        operations_seen = set()
        provision_keys = set()
        add_member_roles = set()
        invite_ttls = set()
        history_modes = set()
        weird_path_chars = set()
        for vector in vectors:
            vid = vector["id"]
            op = vector["operation"]
            operations_seen.add(op)
            self.assertIn(op, ARGS_ALLOWED, vid)
            self.assertTrue(set(vector["args"]) <= ARGS_ALLOWED[op], vid)
            request = vector["request"]
            self.assertEqual(request["method"], METHOD_BY_OPERATION[op], vid)
            self.assertTrue(request["path"].startswith("/v1/"), vid)
            self.assertIsInstance(request["query"], list, vid)
            for pair in request["query"]:
                self.assertEqual(len(pair), 2, vid)
                self.assertTrue(all(isinstance(part, str) for part in pair), vid)
            body = request["body"]
            if body != "empty":
                self.assertIsInstance(body, dict, vid)
                self.assertEqual(set(body), {"json", "absent_keys"}, vid)
                self.assertIsInstance(body["json"], dict, vid)
                for absent in body["absent_keys"]:
                    self.assertNotIn(absent, body["json"], vid)
            if op in EMPTY_BODY_OPS:
                self.assertEqual(body, "empty", f"{vid} must be zero-byte POST")
            response = vector["response"]
            self.assertIsInstance(response["status"], int, vid)
            self.assertIsInstance(response["headers"], dict, vid)
            self.assertIsInstance(response["body_text"], str, vid)
            self.assertIn("result", vector, vid)
            if op in PAGINATED_OPS and "python" in vector["sdks"]:
                self.assertIn("limit", vector["args"], vid)
                self.assertIn(["limit", str(vector["args"]["limit"])],
                              request["query"], vid)
            if op == "getHistoryMessages":
                self.assertEqual(vector.get("openapi_operation"), "getHistory", vid)
                self.assertIsInstance(vector["result"], list, vid)
            if op == "provisionConversation":
                if "client_key" in vector["args"]:
                    provision_keys.add(vector["args"]["client_key"])
                else:
                    provision_keys.add("<omitted>")
                    self.assertIn("client_key", body["absent_keys"], vid)
            if op == "addMember":
                if "role" in vector["args"]:
                    add_member_roles.add("explicit")
                    self.assertNotIn("role", body["absent_keys"], vid)
                else:
                    add_member_roles.add("omitted")
                    self.assertIn("role", body["absent_keys"], vid)
            if op == "createInvitation":
                if "ttl_seconds" in vector["args"]:
                    invite_ttls.add(vector["args"]["ttl_seconds"])
                    self.assertNotIn("ttl_seconds", body["absent_keys"], vid)
                else:
                    invite_ttls.add("<omitted>")
                    self.assertIn("ttl_seconds", body["absent_keys"], vid)
            if op == "getHistory" and "python" in vector["sdks"]:
                if "after" in vector["args"] and "before" not in vector["args"]:
                    history_modes.add("after")
                elif "before" in vector["args"] and "after" not in vector["args"]:
                    history_modes.add("before")
                elif "after" not in vector["args"] and "before" not in vector["args"]:
                    history_modes.add("tail")
            encoded_path = request["path"]
            for encoded, raw in (("%2F", "/"), ("%25", "%"), ("%20", " "),
                                 ("%3F", "?"), ("%23", "#")):
                if encoded in encoded_path:
                    weird_path_chars.add(raw)
            if body == "empty" and op in ("joinOpenGroup", "leaveGroup",
                                          "deleteGroup", "redactMessage",
                                          "revokeInvitation", "acceptInvitation",
                                          "declineInvitation"):
                self.assertEqual(request["query"], [], vid)
        self.assertEqual(operations_seen, set(BASE_OPERATIONS) | {"getHistoryMessages"})
        self.assertEqual(provision_keys, {"<omitted>", "provision-key_1", ""})
        self.assertEqual(add_member_roles, {"omitted", "explicit"})
        self.assertEqual(invite_ttls, {"<omitted>", 0})
        self.assertEqual(history_modes, {"tail", "after", "before"})
        self.assertEqual(weird_path_chars, {"/", "%", " ", "?", "#"})
        # TS-only omit-limit vectors for every paginated endpoint.
        omitted_limit = {
            vector["operation"]
            for vector in vectors
            if "limit" not in vector["args"]
            and vector["request"]["query"] == []
            and vector["sdks"] == ["ts"]
        }
        self.assertEqual(omitted_limit, PAGINATED_OPS)

    def test_subscriptions_schema_and_coverage(self):
        vectors = load_json("http/subscriptions.json")["vectors"]
        self.assertTrue(vectors)
        success_ops = set()
        error_codes = set()
        for vector in vectors:
            vid = vector["id"]
            self.assertEqual(vector["sdks"], ["python"], vid)
            op = vector["operation"]
            self.assertIn(op, SUBSCRIPTION_OPERATIONS, vid)
            self.assertTrue(set(vector["args"]) <= ARGS_ALLOWED[op], vid)
            self.assertIn("token", vector["args"], vid)
            request = vector["request"]
            self.assertEqual(request["method"], METHOD_BY_OPERATION[op], vid)
            self.assertTrue(request["path"].startswith("/v1/subscriptions"), vid)
            self.assertIsInstance(request["query"], list, vid)
            for pair in request["query"]:
                self.assertEqual(len(pair), 2, vid)
                self.assertTrue(all(isinstance(part, str) for part in pair), vid)
            body = request["body"]
            if op in EMPTY_BODY_OPS or request["method"] == "GET":
                self.assertEqual(body, "empty", f"{vid} must be zero-byte request")
            else:
                self.assertIsInstance(body, dict, vid)
                self.assertEqual(set(body), {"json", "absent_keys"}, vid)
                self.assertIsInstance(body["json"], dict, vid)
                for absent in body["absent_keys"]:
                    self.assertNotIn(absent, body["json"], vid)
            response = vector["response"]
            self.assertEqual(set(response), {"status", "headers", "body_text"}, vid)
            self.assertIsInstance(response["status"], int, vid)
            self.assertIsInstance(response["headers"], dict, vid)
            self.assertIsInstance(response["body_text"], str, vid)
            if "result" in vector:
                self.assertEqual(set(vector),
                                 {"id", "sdks", "operation", "args", "request",
                                  "response", "result"}, vid)
                self.assertNotIn("expect", vector, vid)
                success_ops.add(op)
                if response["status"] == 204:
                    self.assertIsNone(vector["result"], vid)
                    self.assertEqual(response["body_text"], "", vid)
                else:
                    self.assertEqual(json.loads(response["body_text"]),
                                     vector["result"], vid)
            else:
                self.assertEqual(set(vector),
                                 {"id", "sdks", "operation", "args", "request",
                                  "response", "expect"}, vid)
                expect = vector["expect"]
                self.assertEqual(set(expect), {"status", "code"}, vid)
                self.assertEqual(expect["status"], response["status"], vid)
                self.assertEqual(json.loads(response["body_text"]),
                                 {"error": expect["code"]}, vid)
                error_codes.add(expect["code"])
        self.assertEqual(success_ops, set(SUBSCRIPTION_OPERATIONS))
        self.assertTrue({
            "lease_lost", "not_quarantined", "cursor_expired",
            "key_conflict", "scope_denied", "unavailable",
        } <= error_codes)
        by_id = {vector["id"]: vector for vector in vectors}
        self.assertEqual(
            by_id["op_create_subscription_defaults"]["request"]["body"]["json"], {})
        self.assertIn(
            "limit",
            by_id["op_lease_deliveries_defaults"]["request"]["body"]["absent_keys"])
        self.assertEqual(
            by_id["op_list_quarantine_paginated"]["request"]["query"],
            [["limit", "50"], ["cursor", "cURSOR_1"]])
        self.assertEqual(
            by_id["op_list_quarantine_omitted_params"]["request"]["query"], [])

    def test_errors_schema_and_required_cases(self):
        vectors = load_json("http/errors.json")["vectors"]
        seen_codes = set()
        ids = set()
        for vector in vectors:
            vid = vector["id"]
            ids.add(vid)
            self.assertEqual(set(vector),
                             {"id", "sdks", "operation", "args",
                              "response", "expect"})
            self.assertIn(vector["operation"], ARGS_ALLOWED, vid)
            response = vector["response"]
            self.assertEqual(set(response), {"status", "headers", "body_text"})
            self.assertIsInstance(response["body_text"], str, vid)
            expect = vector["expect"]
            self.assertEqual(set(expect), {"status", "code"})
            self.assertEqual(expect["status"], response["status"], vid)
            seen_codes.add(expect["code"])
        self.assertTrue(ERROR_CODES <= seen_codes)
        for required in ("error_unknown_code_passthrough",
                         "error_non_json_502_html",
                         "error_empty_502_body",
                         "error_json_missing_error_key",
                         "error_json_non_string_error_ts"):
            self.assertIn(required, ids)
        by_id = {vector["id"]: vector for vector in vectors}
        self.assertEqual(by_id["error_unknown_code_passthrough"]["expect"],
                         {"status": 418, "code": "future_custom_code"})
        self.assertEqual(by_id["error_non_json_502_html"]["response"]["status"], 502)
        self.assertEqual(by_id["error_empty_502_body"]["response"]["body_text"], "")
        self.assertEqual(by_id["error_json_non_string_error_ts"]["sdks"], ["ts"])
        for code in ERROR_CODES:
            matching = [v for v in vectors if v["expect"]["code"] == code]
            self.assertTrue(any("python" in v["sdks"] for v in matching),
                            f"{code} missing shared vector")

    def test_auth_retry_schema_and_required_cases(self):
        vectors = load_json("http/auth_retry.json")["vectors"]
        ids = {vector["id"] for vector in vectors}
        for required in (
            "auth_retry_401_get_single_refresh",
            "auth_retry_401_send_message_mutation",
            "auth_retry_401_twice_stops",
            "auth_retry_concurrent_401_cas_dedup",
            "auth_retry_stale_token_no_retry",
            "auth_no_retry_403_scope_denied",
            "auth_no_retry_503_storage_unavailable",
        ):
            self.assertIn(required, ids)
        for vector in vectors:
            vid = vector["id"]
            self.assertEqual(vector["sdks"], ["ts"], vid)
            self.assertIn(vector["operation"], ARGS_ALLOWED, vid)
            self.assertIsInstance(vector["concurrent"], int, vid)
            self.assertGreaterEqual(vector["concurrent"], 1, vid)
            self.assertIsInstance(vector["provider_tokens"], list, vid)
            self.assertTrue(vector["provider_tokens"], vid)
            for token in vector["provider_tokens"]:
                self.assertEqual(set(token), {"sub", "iat", "exp", "sig"}, vid)
                self.assertTrue(SUB_RE.match(token["sub"]), vid)
                self.assertIsInstance(token["iat"], int, vid)
                self.assertIsInstance(token["exp"], int, vid)
                self.assertTrue(0 < token["exp"] - token["iat"] <= 600, vid)
                self.assertIsInstance(token["sig"], str, vid)
            self.assertIsInstance(vector["responses"], list, vid)
            self.assertTrue(vector["responses"], vid)
            for response in vector["responses"]:
                self.assertEqual(set(response), {"status", "body_text"}, vid)
                self.assertIsInstance(response["status"], int, vid)
                self.assertIsInstance(response["body_text"], str, vid)
            expect = vector["expect"]
            self.assertIsInstance(expect["ok"], bool, vid)
            self.assertIsInstance(expect["http_calls"], int, vid)
            self.assertIsInstance(expect["provider_calls"], int, vid)
            self.assertIsInstance(expect.get("token_sigs"), list, vid)
            self.assertEqual(len(expect["token_sigs"]), expect["http_calls"], vid)
            if "identical_retry_body" in expect:
                self.assertIsInstance(expect["identical_retry_body"], bool, vid)
            if not expect["ok"]:
                self.assertIn(expect["error_type"], {"MessagingError", "StaleTokenError"}, vid)

    def test_integers_schema(self):
        vectors = load_json("json/integers.json")["vectors"]
        field_counts = collections.Counter()
        contexts = set()
        for vector in vectors:
            vid = vector["id"]
            self.assertEqual(set(vector),
                             {"id", "sdks", "context", "field", "body_text",
                              "expect_python", "expect_ts"})
            self.assertEqual(vector["sdks"], ["python", "ts"], vid)
            self.assertIn(vector["context"],
                          {"message", "history", "read_state", "inbox", "hint"}, vid)
            self.assertIn(vector["field"],
                          {"seq", "last_seq", "read_seq", "unread_count",
                           "reply_to_seq"}, vid)
            self.assertIsInstance(vector["body_text"], str, vid)
            json.loads(vector["body_text"])
            field_counts[vector["field"]] += 1
            contexts.add(vector["context"])
            python_expect = vector["expect_python"]
            self.assertIsInstance(python_expect["ok"], bool, vid)
            if "value" in python_expect:
                self.assertIsInstance(python_expect["value"], int, vid)
                self.assertNotIsInstance(python_expect["value"], bool, vid)
            ts_expect = vector["expect_ts"]
            self.assertIsInstance(ts_expect["ok"], bool, vid)
            if ts_expect["ok"]:
                self.assertIsInstance(ts_expect["value"], int, vid)
                self.assertNotIn("error_code", ts_expect, vid)
            else:
                self.assertIn(ts_expect["error_code"],
                              {"unsafe_integer", "invalid_response", "invalid_frame"}, vid)
                self.assertNotIn("value", ts_expect, vid)
        self.assertEqual(set(field_counts), {"seq", "last_seq", "read_seq",
                                             "unread_count", "reply_to_seq"})
        self.assertEqual(field_counts["seq"], 22)  # message.seq + hint.seq
        for field in ("last_seq", "read_seq", "unread_count", "reply_to_seq"):
            self.assertEqual(field_counts[field], 11, field)
        self.assertEqual(contexts, {"message", "history", "read_state", "inbox", "hint"})

    def test_timestamps_schema(self):
        vectors = load_json("json/timestamps.json")["vectors"]
        valid = []
        invalid = []
        for vector in vectors:
            vid = vector["id"]
            self.assertEqual(set(vector), {"id", "sdks", "value", "expect"})
            self.assertEqual(vector["sdks"], ["python", "ts"], vid)
            self.assertIsInstance(vector["value"], str, vid)
            expect = vector["expect"]
            self.assertIsInstance(expect["ok"], bool, vid)
            if expect["ok"]:
                valid.append(vector["value"])
                self.assertEqual(set(expect), {"ok", "epoch_seconds", "micros"})
                self.assertIsInstance(expect["epoch_seconds"], int)
                self.assertTrue(0 <= expect["micros"] <= 999999)
            else:
                invalid.append(vector["value"])
                self.assertEqual(expect, {"ok": False})
        self.assertEqual(len(valid), 7)
        self.assertEqual(len(invalid), 11)
        self.assertIn("0001-01-01T00:00:00.000000Z", valid)
        self.assertIn("0099-12-31T23:59:59.999999Z", valid)
        self.assertIn("2000-02-29T00:00:00.000000Z", valid)
        self.assertIn("9999-12-31T23:59:59.999999Z", valid)
        self.assertIn("2024-02-29T12:34:56.789012Z", valid)
        self.assertIn("1900-02-29T00:00:00.000000Z", invalid)
        self.assertIn("2026-02-30T00:00:00.000000Z", invalid)
        self.assertIn("2025-02-29T00:00:00.000000Z", invalid)
        self.assertIn("", invalid)

    def test_ws_frames_schema(self):
        data = load_json("ws/frames.json")
        self.assertEqual(set(data), {"auth_vectors", "ready_vectors", "hint_vectors"})
        for vector in data["auth_vectors"]:
            self.assertEqual(set(vector),
                             {"id", "sdks", "credential", "conversation_id",
                              "expected_json"})
            parsed = json.loads(vector["expected_json"])
            self.assertEqual(list(parsed.keys()),
                             ["type", "credential", "conversation_id"])
            self.assertEqual(parsed["type"], "auth")
            self.assertEqual(parsed["credential"], vector["credential"])
            self.assertEqual(parsed["conversation_id"], vector["conversation_id"])
            self.assertEqual(vector["expected_json"], compact(parsed))
        for vector in data["ready_vectors"]:
            self.assertEqual(set(vector), {"id", "sdks", "frame_text", "expect"})
            self.assertIsInstance(vector["frame_text"], str)
            self.assertIsInstance(vector["expect"]["ok"], bool)
        for vector in data["hint_vectors"]:
            self.assertEqual(set(vector),
                             {"id", "sdks", "conversation_id", "frame_text", "expect"})
            self.assertIsInstance(vector["conversation_id"], str)
            self.assertIsInstance(vector["frame_text"], str)
            # Every hint vector must be syntactically valid JSON so duplicate-key
            # and field-validation vectors test the intended check, not syntax errors.
            json.loads(vector["frame_text"])
            expect = vector["expect"]
            self.assertIsInstance(expect["ok"], bool)
            if expect["ok"]:
                self.assertIn(expect["event_type"],
                              {"message.created.v1", "message.redacted.v1"})
                self.assertIsInstance(expect["seq"], int)
                self.assertGreaterEqual(expect["seq"], 1)
            else:
                self.assertEqual(set(expect), {"ok"})
        self.assertGreaterEqual(len(data["auth_vectors"]), 2)
        self.assertGreaterEqual(len(data["ready_vectors"]), 8)
        self.assertGreaterEqual(len(data["hint_vectors"]), 18)

    def test_ws_close_codes_schema(self):
        vectors = load_json("ws/close_codes.json")["vectors"]
        pairs = set()
        for vector in vectors:
            vid = vector["id"]
            self.assertEqual(set(vector),
                             {"id", "sdks", "code", "opened", "expect_ts",
                              "expect_python_retryable"})
            self.assertEqual(vector["sdks"], ["python", "ts"], vid)
            self.assertIsInstance(vector["code"], int, vid)
            self.assertIsInstance(vector["opened"], bool, vid)
            self.assertIn(vector["expect_ts"],
                          {"retryable", "terminal", "token_refresh", "opaque_probe"}, vid)
            self.assertIsInstance(vector["expect_python_retryable"], bool, vid)
            pairs.add((vector["code"], vector["opened"]))
        self.assertEqual(pairs, set(CLOSE_PAIRS))

    def test_metadata_schema_and_reference_canonicalization(self):
        vectors = load_json("json/metadata.json")["vectors"]
        for vector in vectors:
            vid = vector["id"]
            self.assertEqual(set(vector), {"id", "sdks", "raw_json", "expect"})
            self.assertEqual(vector["sdks"], ["ts"], vid)
            self.assertIsInstance(vector["raw_json"], str, vid)
            expect = vector["expect"]
            self.assertIsInstance(expect["ok"], bool, vid)
            try:
                canonical = reference_canonicalize_metadata(vector["raw_json"])
                actual_ok = canonical is not None
            except InvalidMetadata:
                canonical = None
                actual_ok = False
            self.assertEqual(actual_ok, expect["ok"], vid)
            if expect["ok"]:
                self.assertEqual(set(expect),
                                 {"ok", "canonical_json", "canonical_bytes"})
                self.assertEqual(expect["canonical_json"],
                                 canonical.decode("utf-8"), vid)
                self.assertEqual(expect["canonical_bytes"], len(canonical), vid)
            else:
                self.assertEqual(expect, {"ok": False}, vid)

    def test_text_schema_and_reference_byte_counts(self):
        vectors = load_json("json/text.json")["vectors"]
        for vector in vectors:
            vid = vector["id"]
            self.assertEqual(vector["sdks"], ["ts"], vid)
            has_text = "text" in vector
            has_units = "code_units" in vector
            self.assertNotEqual(has_text, has_units, vid)
            if has_text:
                self.assertIsInstance(vector["text"], str, vid)
                units = _units_from_text(vector["text"])
            else:
                self.assertTrue(all(isinstance(unit, int) and 0 <= unit <= 0xFFFF
                                    for unit in vector["code_units"]), vid)
                units = list(vector["code_units"])
            repeat = vector.get("repeat", 1)
            self.assertIsInstance(repeat, int, vid)
            self.assertGreaterEqual(repeat, 1, vid)
            units = units * repeat
            expect = vector["expect"]
            self.assertEqual(set(expect), {"utf8_bytes", "valid_message_text"})
            self.assertEqual(expect["utf8_bytes"], reference_utf8_bytes(units), vid)
            self.assertEqual(expect["valid_message_text"],
                             reference_valid_message_text(units), vid)
        by_id = {vector["id"]: vector for vector in vectors}
        self.assertEqual(by_id["text_lone_high_surrogate"]["expect"]["utf8_bytes"], 3)
        self.assertEqual(by_id["text_nul_invalid"]["expect"]["valid_message_text"], False)
        self.assertEqual(by_id["text_astral_2048_valid"]["expect"]["utf8_bytes"], 8192)
        self.assertEqual(by_id["text_astral_2049_invalid"]["expect"]["utf8_bytes"], 8196)

    def test_sync_trace_schema(self):
        for rel in EXPECTED_FILES:
            if not rel.startswith("sync/"):
                continue
            data = load_json(rel)
            self.assertEqual(set(data), {"traces"})
            for trace in data["traces"]:
                vid = trace["id"]
                self.assertEqual(set(trace),
                                 {"id", "sdks", "conversation_id", "initial_cursor",
                                  "page_limit", "seed_messages", "tokens",
                                  "initial_history", "steps", "expect"})
                self.assertRegex(trace["conversation_id"], UUID_LOWER_RE)
                self.assertIsInstance(trace["initial_cursor"], int, vid)
                self.assertGreaterEqual(trace["initial_cursor"], 0, vid)
                self.assertIsInstance(trace["page_limit"], int, vid)
                self.assertGreater(trace["page_limit"], 0, vid)
                self.assertIsInstance(trace["seed_messages"], list, vid)
                if "python" in trace["sdks"]:
                    self.assertEqual(trace["seed_messages"], [], vid)
                self.assertIsInstance(trace["tokens"], list, vid)
                self.assertTrue(trace["tokens"], vid)
                self.assertTrue(all(isinstance(token, str) and token
                                    for token in trace["tokens"]), vid)
                for message in trace["initial_history"]:
                    self._validate_message(message, vid)
                for step in trace["steps"]:
                    self._validate_step(step, trace, vid)
                expect = trace["expect"]
                self.assertIsInstance(expect["cursor"], int, vid)
                self.assertIsInstance(expect["delivered_seqs"], list, vid)
                self.assertIsInstance(expect["redacted_seqs"], list, vid)
                self.assertIn("terminal_error", expect, vid)
                if expect["terminal_error"] is not None:
                    self.assertEqual(set(expect["terminal_error"]), {"type", "code"}, vid)
                    self.assertIsInstance(expect["terminal_error"]["type"], str, vid)
                if "degraded_reasons" in expect:
                    self.assertIsInstance(expect["degraded_reasons"], list, vid)
                    if expect["degraded_reasons"] and "python" in trace["sdks"]:
                        self.fail(f"{vid}: python trace cannot assert TS degraded reasons")
                if "message_texts" in expect:
                    self.assertIsInstance(expect["message_texts"], dict, vid)
                    for key, value in expect["message_texts"].items():
                        self.assertRegex(key, r"^[1-9][0-9]*$")
                        self.assertTrue(value is None or isinstance(value, str), vid)
                for bound in ("ws_connects_min", "http_history_calls_max"):
                    if bound in expect:
                        self.assertIsInstance(expect[bound], int, vid)
                        self.assertGreaterEqual(expect[bound], 0, vid)

    def _validate_message(self, message, vid):
        self.assertIsInstance(message, dict, vid)
        self.assertIn("seq", message, vid)
        self.assertIsInstance(message["seq"], int, vid)
        self.assertGreaterEqual(message["seq"], 1, vid)
        self.assertRegex(message["id"], UUID_LOWER_RE)
        self.assertRegex(message["sender"], r"^(human|agent|service):[A-Za-z0-9._-]{1,128}$")
        self.assertRegex(message["created_at"], CREATED_AT_RE)
        if "redacted_at" in message:
            self.assertNotIn("text", message, vid)
            self.assertNotIn("reply_to_seq", message, vid)
            self.assertNotIn("mentions", message, vid)
            self.assertNotIn("metadata", message, vid)
            self.assertRegex(message["redacted_at"], CREATED_AT_RE)
        else:
            self.assertIsInstance(message.get("text"), str, vid)
            self.assertTrue(message["text"])

    def _validate_hint(self, hint, vid):
        self.assertEqual(set(hint),
                         {"schema_version", "event_id", "event_type", "app",
                          "conversation_id", "seq", "created_at"}, vid)
        self.assertEqual(hint["schema_version"], 1, vid)
        self.assertRegex(hint["event_id"], UUID_LOWER_RE)
        self.assertIn(hint["event_type"],
                      {"message.created.v1", "message.redacted.v1"}, vid)
        self.assertRegex(hint["app"], r"^[A-Za-z0-9._-]{1,128}$")
        self.assertRegex(hint["conversation_id"], UUID_LOWER_RE)
        self.assertIsInstance(hint["seq"], int, vid)
        self.assertGreaterEqual(hint["seq"], 1, vid)
        self.assertRegex(hint["created_at"], CREATED_AT_RE)

    def _validate_step(self, step, trace, vid):
        self.assertIn(step["op"], SYNC_STEP_OPS, vid)
        op = step["op"]
        if op == "ws_hint":
            self._validate_hint(step["hint"], vid)
            self.assertEqual(step["hint"]["conversation_id"],
                             trace["conversation_id"], vid)
        elif op == "ws_close":
            self.assertIsInstance(step["code"], int, vid)
            self.assertIsInstance(step["reason"], str, vid)
            self.assertIsInstance(step["opened"], bool, vid)
        elif op == "server_add_message":
            self._validate_message(step["message"], vid)
        elif op == "server_redact":
            self.assertIsInstance(step["seq"], int, vid)
            self.assertRegex(step["redacted_at"], CREATED_AT_RE)
        elif op == "server_set_http_error":
            self.assertIsInstance(step["status"], int, vid)
            self.assertIsInstance(step["code"], str, vid)
            if "once" in step:
                self.assertIsInstance(step["once"], bool, vid)
        elif op == "server_reset_last_seq":
            self.assertIsInstance(step["last_seq"], int, vid)
            self.assertGreaterEqual(step["last_seq"], 0, vid)
        elif op == "sender_ack":
            self._validate_message(step["message"], vid)
        elif op == "advance_ms":
            self.assertIsInstance(step["ms"], int, vid)
            self.assertGreaterEqual(step["ms"], 0, vid)


# ---------------------------------------------------------------------------
# Python execution: HTTP operations and errors
# ---------------------------------------------------------------------------

class HttpOperationsTest(unittest.TestCase):
    def test_all_python_operation_vectors_execute_against_reference_client(self):
        vectors = load_json("http/operations.json")["vectors"]
        executed = 0
        for vector in vectors:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                response = vector["response"]
                handler = QueuedHTTP.reply(response["status"], response["body_text"])
                client = make_client(handler)
                result = call_operation(client, vector["operation"], vector["args"])
                self.assertEqual(len(handler.calls), 1)
                request = handler.calls[0]
                expected_request = vector["request"]
                self.assertEqual(request.get_method(), expected_request["method"])
                parsed_url = urlsplit(request.full_url)
                self.assertEqual(parsed_url.path, expected_request["path"])
                query = [list(pair) for pair in parse_qsl(
                    parsed_url.query, keep_blank_values=True)]
                self.assertEqual(query, expected_request["query"])
                self.assertEqual(header_value(request, "Authorization"),
                                 "Bearer fixture-token")
                body = expected_request["body"]
                if body == "empty":
                    self.assertTrue(request.data is None or request.data == b"")
                else:
                    self.assertIsNotNone(request.data)
                    parsed_body = json.loads(request.data.decode("utf-8"))
                    self.assertEqual(parsed_body, body["json"])
                    for key in body["absent_keys"]:
                        self.assertNotIn(key, parsed_body)
                expected_result = vector.get("result_python", vector["result"])
                self.assertEqual(result, expected_result)
        self.assertGreater(executed, 0)


class HttpErrorsTest(unittest.TestCase):
    def test_all_python_error_vectors_raise_exact_messaging_error(self):
        vectors = load_json("http/errors.json")["vectors"]
        executed = 0
        for vector in vectors:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                response = vector["response"]
                handler = QueuedHTTP.error(response["status"], response["body_text"])
                client = make_client(handler)
                with self.assertRaises(MessagingError) as raised:
                    call_operation(client, vector["operation"], vector["args"])
                self.assertEqual(len(handler.calls), 1)
                expect = vector["expect"]
                self.assertEqual(raised.exception.status, expect["status"])
                self.assertEqual(raised.exception.code, expect["code"])
                expected_type = EXPECTED_ERROR_TYPES.get(
                    expect["code"], MessagingError)
                self.assertIsInstance(raised.exception, expected_type)
                if expected_type is MessagingError:
                    self.assertIs(type(raised.exception), MessagingError)
        self.assertGreater(executed, 0)


class HttpSubscriptionsTest(unittest.TestCase):
    def test_all_python_subscription_vectors_execute_against_reference_client(self):
        vectors = load_json("http/subscriptions.json")["vectors"]
        executed = 0
        for vector in vectors:
            self.assertEqual(vector["sdks"], ["python"], vector["id"])
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                response = vector["response"]
                if "expect" in vector:
                    handler = QueuedHTTP.error(
                        response["status"], response["body_text"])
                else:
                    handler = QueuedHTTP.reply(
                        response["status"], response["body_text"])
                client = make_client(handler)
                if "expect" in vector:
                    with self.assertRaises(MessagingError) as raised:
                        call_operation(client, vector["operation"], vector["args"])
                    expect = vector["expect"]
                    self.assertEqual(raised.exception.status, expect["status"])
                    self.assertEqual(raised.exception.code, expect["code"])
                    expected_type = EXPECTED_ERROR_TYPES.get(
                        expect["code"], MessagingError)
                    self.assertIsInstance(raised.exception, expected_type)
                    if expected_type is MessagingError:
                        self.assertIs(type(raised.exception), MessagingError)
                else:
                    result = call_operation(
                        client, vector["operation"], vector["args"])
                    self.assertEqual(result, vector["result"])
                self.assertEqual(len(handler.calls), 1)
                request = handler.calls[0]
                expected_request = vector["request"]
                self.assertEqual(request.get_method(),
                                 expected_request["method"])
                parsed_url = urlsplit(request.full_url)
                self.assertEqual(parsed_url.path, expected_request["path"])
                query = [list(pair) for pair in parse_qsl(
                    parsed_url.query, keep_blank_values=True)]
                self.assertEqual(query, expected_request["query"])
                self.assertEqual(header_value(request, "Authorization"),
                                 "Bearer " + vector["args"]["token"])
                body = expected_request["body"]
                if body == "empty":
                    self.assertTrue(request.data is None or request.data == b"")
                else:
                    self.assertIsNotNone(request.data)
                    parsed_body = json.loads(request.data.decode("utf-8"))
                    self.assertEqual(parsed_body, body["json"])
                    for key in body["absent_keys"]:
                        self.assertNotIn(key, parsed_body)
        self.assertGreater(executed, 0)


# ---------------------------------------------------------------------------
# Python execution: integers, timestamps, WS frames, close codes
# ---------------------------------------------------------------------------

class JsonIntegersTest(unittest.TestCase):
    def _run_vector(self, vector):
        body = vector["body_text"].encode("utf-8")
        context = vector["context"]
        field = vector["field"]
        if context == "message" and field == "seq":
            client = make_client(QueuedHTTP.reply(200, vector["body_text"]))
            parsed = client.send(CONV, "key-1", "hello")
            try:
                value = RoomSyncer._message_seq(parsed)
            except SyncGapError:
                return False, None
            return True, value
        if context == "message" and field == "reply_to_seq":
            client = make_client(QueuedHTTP.reply(200, vector["body_text"]))
            parsed = client.send(CONV, "key-1", "hello")
            value = parsed.get("reply_to_seq")
            return True, value if isinstance(value, int) and not isinstance(value, bool) else None
        if context == "history" and field == "last_seq":
            client = make_client(QueuedHTTP.reply(200, vector["body_text"]))
            parsed = client.history_page(CONV, after=0, limit=50)
            value = parsed["last_seq"]
            return True, value if isinstance(value, int) and not isinstance(value, bool) else None
        if context == "read_state" and field == "read_seq":
            client = make_client(QueuedHTTP.reply(200, vector["body_text"]))
            parsed = client.mark_read(CONV, 1)
            value = parsed["read_seq"]
            return True, value if isinstance(value, int) and not isinstance(value, bool) else None
        if context == "inbox" and field == "unread_count":
            client = make_client(QueuedHTTP.reply(200, vector["body_text"]))
            parsed = client.list_conversations(limit=50)
            value = parsed["conversations"][0]["unread_count"]
            return True, value if isinstance(value, int) and not isinstance(value, bool) else None
        if context == "hint" and field == "seq":
            subscription = LiveSubscription(FakeRawWS(vector["body_text"]),
                                            conversation_id=CONV)
            try:
                parsed = subscription.recv_hint()
            except WebSocketError:
                return False, None
            return True, parsed["seq"]
        raise AssertionError(f"unhandled context/field {context}/{field}")

    def test_all_python_integer_vectors_match_expect_python(self):
        vectors = load_json("json/integers.json")["vectors"]
        executed = 0
        for vector in vectors:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                ok, value = self._run_vector(vector)
                expected = vector["expect_python"]
                self.assertEqual(ok, expected["ok"])
                self.assertEqual(value, expected.get("value"))
        self.assertGreater(executed, 0)


class JsonTimestampsTest(unittest.TestCase):
    def test_all_timestamp_vectors_via_hint_created_at_validation(self):
        vectors = load_json("json/timestamps.json")["vectors"]
        executed = 0
        for vector in vectors:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                hint = {
                    "schema_version": 1,
                    "event_id": "00000000-0000-4000-8000-000000000001",
                    "event_type": "message.created.v1",
                    "app": "demo",
                    "conversation_id": CONV,
                    "seq": 1,
                    "created_at": vector["value"],
                }
                frame = compact({"type": "hint", "hint": hint})
                subscription = LiveSubscription(FakeRawWS(frame),
                                                conversation_id=CONV)
                expect = vector["expect"]
                if expect["ok"]:
                    parsed = subscription.recv_hint()
                    self.assertEqual(parsed["created_at"], vector["value"])
                    moment = datetime.strptime(
                        vector["value"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(
                            tzinfo=timezone.utc)
                    delta = moment - datetime(1970, 1, 1, tzinfo=timezone.utc)
                    epoch_seconds = delta.days * 86400 + delta.seconds
                    self.assertEqual(expect["epoch_seconds"], epoch_seconds)
                    self.assertEqual(expect["micros"], moment.microsecond)
                else:
                    with self.assertRaises(WebSocketError):
                        subscription.recv_hint()
        self.assertGreater(executed, 0)


class WsFramesTest(unittest.TestCase):
    def test_auth_frame_vectors_exact_compact_json(self):
        data = load_json("ws/frames.json")
        executed = 0
        for vector in data["auth_vectors"]:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                conn = ScriptedWSConnection(['{"type":"ready"}'])
                with mock.patch.object(WebSocketConnection, "connect", return_value=conn):
                    subscription = LiveSubscription.open(
                        "ws://fixture.test/v1/ws", vector["credential"],
                        vector["conversation_id"], timeout=1.0)
                    subscription.close()
                self.assertEqual(conn.sent, [vector["expected_json"]])
                self.assertTrue(conn.closed)
        self.assertGreater(executed, 0)

    def test_ready_frame_vectors(self):
        data = load_json("ws/frames.json")
        executed = 0
        for vector in data["ready_vectors"]:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                conn = ScriptedWSConnection([vector["frame_text"]])
                with mock.patch.object(WebSocketConnection, "connect", return_value=conn):
                    if vector["expect"]["ok"]:
                        subscription = LiveSubscription.open(
                            "ws://fixture.test/v1/ws", "cred", CONV, timeout=1.0)
                        subscription.close()
                    else:
                        with self.assertRaises(WebSocketError):
                            LiveSubscription.open("ws://fixture.test/v1/ws", "cred",
                                                  CONV, timeout=1.0)
        self.assertGreater(executed, 0)

    def test_hint_frame_vectors(self):
        data = load_json("ws/frames.json")
        executed = 0
        for vector in data["hint_vectors"]:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                subscription = LiveSubscription(
                    FakeRawWS(vector["frame_text"]),
                    conversation_id=vector["conversation_id"])
                expect = vector["expect"]
                if expect["ok"]:
                    parsed = subscription.recv_hint()
                    self.assertEqual(parsed["event_type"], expect["event_type"])
                    self.assertEqual(parsed["seq"], expect["seq"])
                else:
                    with self.assertRaises(WebSocketError):
                        subscription.recv_hint()
        self.assertGreater(executed, 0)


class WsCloseCodesTest(unittest.TestCase):
    def test_python_retryable_matches_reference_room_syncer(self):
        vectors = load_json("ws/close_codes.json")["vectors"]
        executed = 0
        for vector in vectors:
            if "python" not in vector["sdks"]:
                continue
            executed += 1
            ACTUAL_EXECUTED_IDS.add(vector["id"])
            with self.subTest(vector=vector["id"]):
                code = vector["code"]
                if code == 1006:
                    error = WebSocketError("connection closed unexpectedly")
                else:
                    error = WebSocketClosed(code, "reason")
                self.assertEqual(
                    RoomSyncer._retryable(error, True),
                    vector["expect_python_retryable"])
                self.assertFalse(RoomSyncer._retryable(error, False))
        self.assertGreater(executed, 0)


# ---------------------------------------------------------------------------
# Deterministic RoomSyncer trace harness
# ---------------------------------------------------------------------------

class FakeClock:
    def __init__(self):
        self._now = 0.0

    def monotonic(self):
        return self._now

    def sleep(self, seconds):
        # Deterministic no-op clock method; never blocks or waits.
        return None

    def advance_ms(self, ms):
        self._now += ms / 1000.0


class SyncAttempt:
    def __init__(self, index, credential, conversation_id):
        self.index = index
        self.credential = credential
        self.conversation_id = conversation_id
        self.opened = False
        self.ready_pending = False
        self.ready = False
        self.close_event = None
        self.client_closed = False
        self.open_failed = False
        self.frames = collections.deque()
        self.sent_frames = []


class FakeRawConn:
    def __init__(self, harness, attempt):
        self.harness = harness
        self.attempt = attempt

    def send_text(self, text):
        with self.harness.cond:
            self.attempt.sent_frames.append(text)
            self.harness.cond.notify_all()

    def recv_text(self, timeout=None):
        h = self.harness
        a = self.attempt
        with h.cond:
            while True:
                if a.client_closed:
                    raise WebSocketError("websocket is closed")
                if a.frames:
                    return a.frames.popleft()
                if a.ready and a.close_event is not None:
                    code, reason, _opened = a.close_event
                    if code == 1006:
                        raise WebSocketError("connection closed unexpectedly")
                    raise WebSocketClosed(code, reason)
                if not a.ready:
                    if a.close_event is not None:
                        code, reason, _opened = a.close_event
                        if code == 1006:
                            raise WebSocketError("connection closed unexpectedly")
                        raise WebSocketClosed(code, reason)
                    if a.ready_pending:
                        a.ready_pending = False
                        a.ready = True
                        h.cond.notify_all()
                        return '{"type":"ready"}'
                if h.shutdown:
                    raise WebSocketError("harness stopped")
                if not h.cond.wait(timeout=5.0):
                    raise AssertionError("fake websocket receive timed out")

    def close(self, code=1000, reason=""):
        with self.harness.cond:
            self.attempt.client_closed = True
            self.harness.cond.notify_all()


class SyncTraceHarness:
    def __init__(self, conversation_id, initial_history):
        self.conversation_id = conversation_id
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.shutdown = False
        self.messages = {}
        for message in initial_history:
            copied = copy.deepcopy(message)
            self.messages[copied["seq"]] = copied
        self.last_seq = max(self.messages) if self.messages else 0
        self.http_error = None
        self.http_history_calls = 0
        self.http_requests = []
        self.ws_connects = 0
        self.attempts = []
        self.driver = None

    # -- server state mutations -----------------------------------------
    def add_message(self, message):
        with self.cond:
            copied = copy.deepcopy(message)
            self.messages[copied["seq"]] = copied
            if copied["seq"] > self.last_seq:
                self.last_seq = copied["seq"]
            self.cond.notify_all()

    def redact(self, seq, redacted_at):
        with self.cond:
            original = self.messages.get(seq)
            if original is None:
                raise AssertionError(f"cannot redact missing seq {seq}")
            self.messages[seq] = {
                "id": original["id"],
                "seq": seq,
                "sender": original["sender"],
                "created_at": original["created_at"],
                "redacted_at": redacted_at,
            }
            self.cond.notify_all()

    def set_http_error(self, status, code, once=False):
        with self.cond:
            self.http_error = {"status": status, "code": code, "once": once}

    def clear_http_error(self):
        with self.cond:
            self.http_error = None

    def reset_last_seq(self, last_seq):
        with self.cond:
            self.last_seq = last_seq
            self.cond.notify_all()

    # -- fake HTTP history endpoint -------------------------------------
    def open(self, request, timeout=None):
        method = request.get_method()
        parts = urlsplit(request.full_url)
        expected_path = "/v1/conversations/" + quote(self.conversation_id, safe="") + "/messages"
        with self.cond:
            self.http_requests.append((method, parts.path, parts.query))
            if method != "GET" or parts.path != expected_path:
                raise AssertionError(
                    f"unexpected fixture HTTP request {method} {parts.path}")
            self.http_history_calls += 1
            if self.http_error is not None:
                error = self.http_error
                if error["once"]:
                    self.http_error = None
                body = compact({"error": error["code"]}).encode("utf-8")
                raise make_http_error(request.full_url, error["status"], body)
            params = dict(parse_qsl(parts.query, keep_blank_values=True))
            limit = int(params.get("limit", "50"))
            after = int(params["after"]) if "after" in params else None
            before = int(params["before"]) if "before" in params else None
            ordered = [self.messages[seq] for seq in sorted(self.messages)]
            if after is not None:
                page = [item for item in ordered if item["seq"] > after][:limit]
            elif before is not None:
                eligible = [item for item in ordered if item["seq"] < before]
                page = eligible[-limit:] if limit > 0 else []
            else:
                page = ordered[-limit:] if limit > 0 else []
            body_bytes = compact({
                "messages": copy.deepcopy(page),
                "last_seq": self.last_seq,
            }).encode("utf-8")
        return FakeReply(200, body_bytes)

    # -- fake WebSocket server ------------------------------------------
    def register_attempt(self, credential, conversation_id):
        with self.cond:
            attempt = SyncAttempt(len(self.attempts), credential, conversation_id)
            self.attempts.append(attempt)
            self.ws_connects += 1
            self.cond.notify_all()
            return attempt

    def has_pending_attempt(self):
        return any(
            not attempt.opened and not attempt.ready
            and attempt.close_event is None and not attempt.open_failed
            and not attempt.client_closed
            for attempt in self.attempts
        )

    def active_ready_attempt(self):
        candidates = [
            attempt for attempt in self.attempts
            if attempt.ready and attempt.close_event is None
            and not attempt.client_closed
        ]
        if not candidates:
            raise AssertionError("no active ready WebSocket connection")
        return candidates[-1]


class TraceDriver:
    def __init__(self, harness):
        self.harness = harness
        self.commands = collections.deque()
        self.next_id = 0
        self.started_id = 0
        self.completed_id = 0
        self.running_id = None
        self.errors = []
        self.thread = threading.Thread(
            target=self._loop, name="fixture-trace-driver", daemon=True)
        self.thread.start()

    def submit(self, fn):
        with self.harness.cond:
            self.next_id += 1
            command_id = self.next_id
            self.commands.append((command_id, fn))
            self.harness.cond.notify_all()
            return command_id

    def wait_completed(self, command_id):
        with self.harness.cond:
            ok = self.harness.cond.wait_for(
                lambda: self.completed_id >= command_id, timeout=5.0)
            if not ok:
                raise AssertionError(f"trace command {command_id} timed out")

    def _loop(self):
        harness = self.harness
        while True:
            with harness.cond:
                while not self.commands and not harness.shutdown:
                    if not harness.cond.wait(timeout=5.0):
                        continue
                if not self.commands and harness.shutdown:
                    return
                command_id, fn = self.commands.popleft()
                self.started_id = command_id
                self.running_id = command_id
                harness.cond.notify_all()
            error = None
            try:
                fn()
            except BaseException as exc:  # recorded and asserted by expectation
                error = exc
            with harness.cond:
                if error is not None:
                    self.errors.append(error)
                self.completed_id = command_id
                self.running_id = None
                harness.cond.notify_all()


def _map_terminal_error(error):
    if isinstance(error, MessagingError):
        return {"type": "MessagingError", "code": error.code}
    if isinstance(error, WebSocketClosed):
        return {"type": "WebSocketClosedError", "code": error.code}
    if isinstance(error, SyncGapError):
        return {"type": "SyncGapError", "code": "sync_gap"}
    if isinstance(error, WebSocketError):
        return {"type": "WebSocketError", "code": "websocket_error"}
    return {"type": type(error).__name__, "code": None}


def run_sync_trace(trace):
    conv = trace["conversation_id"]
    clock = FakeClock()
    harness = SyncTraceHarness(conv, trace["initial_history"])
    tokens = list(trace["tokens"])
    token_index = [0]

    def token_provider():
        with harness.cond:
            index = min(token_index[0], len(tokens) - 1)
            token_index[0] += 1
            return tokens[index]

    client = Client("http://fixture.test", lambda: "fixture-client-token")
    client.http = harness
    delivered = []
    redacted = []

    def on_message(message):
        delivered.append(message["seq"])

    def on_redaction(message):
        redacted.append(message["seq"])

    syncer = RoomSyncer(
        client,
        "ws://fixture.test/v1/ws",
        conv,
        token_provider=token_provider,
        cursor=trace["initial_cursor"],
        page_limit=trace["page_limit"],
        on_message=on_message,
        on_redaction=on_redaction,
        backoff_base=0.0,
        backoff_max=0.0,
        empty_retry_delay=0.0,
        timeout=5.0,
    )
    original_on_hint = syncer._on_hint
    hint_calls = [0]

    def wrapped_on_hint(hint):
        try:
            return original_on_hint(hint)
        finally:
            with harness.cond:
                hint_calls[0] += 1
                harness.cond.notify_all()

    syncer._on_hint = wrapped_on_hint

    def fake_connect(ws_url, *, headers=None, origin=None, timeout=10.0,
                     rcvbuf=None, ssl_context=None, auto_pong=True):
        attempt = harness.register_attempt(None, conv)
        with harness.cond:
            while True:
                if attempt.close_event is not None:
                    code, reason, _opened = attempt.close_event
                    if code == 1006:
                        raise WebSocketError("connection closed unexpectedly")
                    raise WebSocketClosed(code, reason)
                if attempt.opened:
                    return FakeRawConn(harness, attempt)
                if harness.shutdown or attempt.client_closed:
                    raise WebSocketError("harness stopped")
                if not harness.cond.wait(timeout=5.0):
                    raise AssertionError("trace ws connect timed out")

    def settle_once():
        def done():
            with syncer._cond:
                if syncer._stopping:
                    return True
                if syncer._terminal is not None:
                    return False
                return not syncer._work_pending_locked()

        syncer._wait_until(done, "settle", 5.0, True)

    driver = TraceDriver(harness)
    harness.driver = driver
    try:
        with mock.patch.object(messaging, "time", clock), \
                mock.patch.object(WebSocketConnection, "connect", side_effect=fake_connect):
            for step in trace["steps"]:
                op = step["op"]
                if op == "start":
                    driver.submit(syncer.start)
                elif op == "ws_open":
                    with harness.cond:
                        ok = harness.cond.wait_for(
                            lambda: any(
                                not a.opened and not a.ready
                                and a.close_event is None and not a.open_failed
                                and not a.client_closed
                                for a in harness.attempts),
                            timeout=5.0)
                        if not ok:
                            raise AssertionError(f"{trace['id']}: no pending ws attempt")
                        attempts = [
                            a for a in harness.attempts
                            if not a.opened and not a.ready
                            and a.close_event is None and not a.open_failed
                            and not a.client_closed
                        ]
                        attempt = attempts[-1]
                        attempt.opened = True
                        harness.cond.notify_all()
                        ok = harness.cond.wait_for(
                            lambda a=attempt: bool(a.sent_frames) or a.client_closed,
                            timeout=5.0)
                        if not ok:
                            raise AssertionError(f"{trace['id']}: auth frame not sent after open")
                        if attempt.sent_frames:
                            auth_payload = json.loads(attempt.sent_frames[0])
                            attempt.credential = auth_payload.get("credential")
                elif op == "ws_ready":
                    with harness.cond:
                        candidates = [
                            a for a in harness.attempts
                            if a.opened and not a.ready and not a.ready_pending
                            and a.close_event is None
                            and not a.open_failed and not a.client_closed
                        ]
                        if not candidates:
                            raise AssertionError(f"{trace['id']}: no ws attempt for ready")
                        attempt = candidates[-1]
                        command_id = driver.running_id
                        if command_id is None:
                            raise AssertionError(f"{trace['id']}: ws_ready with idle driver")
                        attempt.ready_pending = True
                        harness.cond.notify_all()
                        ok = harness.cond.wait_for(
                            lambda: driver.completed_id >= command_id, timeout=5.0)
                        if not ok:
                            raise AssertionError(f"{trace['id']}: command did not finish after ready")
                elif op == "ws_hint":
                    attempt = harness.active_ready_attempt()
                    hint = step["hint"]
                    frame = compact({"type": "hint", "hint": hint})
                    with harness.cond:
                        before_calls = hint_calls[0]
                        attempt.frames.append(frame)
                        harness.cond.notify_all()
                        ok = harness.cond.wait_for(
                            lambda: hint_calls[0] > before_calls,
                            timeout=5.0)
                        if not ok:
                            raise AssertionError(f"{trace['id']}: hint was not processed")
                elif op == "ws_close":
                    code = step["code"]
                    reason = step.get("reason", "")
                    opened = step.get("opened", True)
                    wait_command = None
                    with harness.cond:
                        pending = [
                            a for a in harness.attempts
                            if not a.ready and a.close_event is None
                            and not a.open_failed and not a.client_closed
                        ]
                        ready = [
                            a for a in harness.attempts
                            if a.ready and a.close_event is None
                            and not a.client_closed
                        ]
                        if pending:
                            attempt = pending[-1]
                            wait_command = driver.running_id
                            attempt.close_event = (code, reason, opened)
                            harness.cond.notify_all()
                        elif ready:
                            attempt = ready[-1]
                            attempt.close_event = (code, reason, opened)
                            harness.cond.notify_all()
                        else:
                            raise AssertionError(f"{trace['id']}: no ws connection to close")
                    if wait_command is not None:
                        with harness.cond:
                            ok = harness.cond.wait_for(
                                lambda: driver.completed_id >= wait_command
                                or driver.running_id != wait_command,
                                timeout=5.0)
                            if not ok:
                                raise AssertionError(f"{trace['id']}: close before ready timed out")
                    else:
                        with syncer._cond:
                            ok = syncer._cond.wait_for(
                                lambda: syncer._terminal is not None or syncer._stopping,
                                timeout=5.0)
                            if not ok:
                                raise AssertionError(f"{trace['id']}: close not observed")
                elif op == "server_add_message":
                    harness.add_message(step["message"])
                elif op == "server_redact":
                    harness.redact(step["seq"], step["redacted_at"])
                elif op == "server_set_http_error":
                    harness.set_http_error(step["status"], step["code"],
                                           step.get("once", False))
                elif op == "server_clear_http_error":
                    harness.clear_http_error()
                elif op == "server_reset_last_seq":
                    harness.reset_last_seq(step["last_seq"])
                elif op == "sender_ack":
                    message = copy.deepcopy(step["message"])
                    command_id = driver.submit(
                        lambda msg=message: syncer.record_sent_message(msg))
                    driver.wait_completed(command_id)
                elif op == "advance_ms":
                    clock.advance_ms(step["ms"])
                    with harness.cond:
                        harness.cond.notify_all()
                elif op == "settle":
                    with harness.cond:
                        already_pending = harness.has_pending_attempt()
                    if not already_pending:
                        command_id = driver.submit(settle_once)
                        with harness.cond:
                            ok = harness.cond.wait_for(
                                lambda: driver.completed_id >= command_id
                                or harness.has_pending_attempt(),
                                timeout=5.0)
                            if not ok:
                                raise AssertionError(f"{trace['id']}: settle timed out")
                elif op == "stop":
                    command_id = driver.submit(syncer.close)
                    driver.wait_completed(command_id)
                else:
                    raise AssertionError(f"unknown step {op}")
    finally:
        try:
            syncer.close()
        except Exception:
            pass
        with harness.cond:
            harness.shutdown = True
            for attempt in harness.attempts:
                attempt.client_closed = True
            harness.cond.notify_all()
        driver.thread.join(timeout=2.0)

    errors = [_map_terminal_error(error) for error in driver.errors]
    message_texts = {
        str(message["seq"]): message.get("text")
        for message in syncer.messages
    }
    ws_tokens = [
        json.loads(attempt.sent_frames[0])["credential"]
        for attempt in harness.attempts
        if attempt.sent_frames
    ]
    return {
        "cursor": syncer.cursor,
        "delivered_seqs": delivered,
        "redacted_seqs": redacted,
        "message_texts": message_texts,
        "errors": errors,
        "ws_connects": harness.ws_connects,
        "ws_tokens": ws_tokens,
        "http_history_calls": harness.http_history_calls,
    }


class SyncTraceExecutionTest(unittest.TestCase):
    def test_all_python_sync_traces(self):
        executed = 0
        for rel in EXPECTED_FILES:
            if not rel.startswith("sync/"):
                continue
            for trace in load_json(rel)["traces"]:
                if "python" not in trace["sdks"]:
                    continue
                executed += 1
                ACTUAL_EXECUTED_IDS.add(trace["id"])
                with self.subTest(trace=trace["id"]):
                    actual = run_sync_trace(trace)
                    expect = trace["expect"]
                    self.assertEqual(actual["cursor"], expect["cursor"])
                    self.assertEqual(actual["delivered_seqs"], expect["delivered_seqs"])
                    self.assertEqual(actual["redacted_seqs"], expect["redacted_seqs"])
                    if "message_texts" in expect:
                        self.assertEqual(actual["message_texts"], expect["message_texts"])
                    terminal = expect["terminal_error"]
                    if terminal is None:
                        self.assertEqual(actual["errors"], [])
                    else:
                        self.assertTrue(actual["errors"],
                                        f"{trace['id']}: expected terminal error")
                        self.assertEqual(actual["errors"][-1], terminal)
                    if "degraded_reasons" in expect:
                        self.assertEqual(expect["degraded_reasons"], [])
                    if "ws_connects_min" in expect:
                        self.assertGreaterEqual(actual["ws_connects"],
                                                expect["ws_connects_min"])
                    if "expected_ws_tokens" in expect:
                        self.assertEqual(actual["ws_tokens"],
                                         expect["expected_ws_tokens"])
                    if "http_history_calls_max" in expect:
                        self.assertLessEqual(actual["http_history_calls"],
                                             expect["http_history_calls_max"])
        self.assertGreater(executed, 0)


def tearDownModule():
    expected_python = set()
    skipped = []
    for _, entity_id, sdks in fixture_entities():
        if "python" in sdks:
            expected_python.add(entity_id)
        else:
            skipped.append(entity_id)
    print(f"[python fixtures] executed={len(ACTUAL_EXECUTED_IDS)} "
          f"skipped_ts_only={len(skipped)} ids=[{','.join(sorted(skipped))}]")
    if ACTUAL_EXECUTED_IDS and ACTUAL_EXECUTED_IDS != expected_python:
        missing = sorted(expected_python - ACTUAL_EXECUTED_IDS)
        extra = sorted(ACTUAL_EXECUTED_IDS - expected_python)
        raise AssertionError(
            f"executed python fixture mismatch: missing={missing} extra={extra}")


if __name__ == "__main__":
    unittest.main()
