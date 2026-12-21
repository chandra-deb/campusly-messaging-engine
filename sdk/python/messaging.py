"""Synchronous v1 reference client. Obtain a messaging token for each request."""
import base64
import collections
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import random
import re
import select
import socket
import ssl
import struct
import threading
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, build_opener, HTTPRedirectHandler

WS_CLOSE_NORMAL = 1000
WS_CLOSE_SERVICE_RESTART = 1012
WS_CLOSE_AUTH_FAILED = 4401
WS_CLOSE_NOT_AUTHORIZED = 4403
WS_CLOSE_ADMISSION_INVALID = 4408
WS_CLOSE_SLOW_CONSUMER = 4409
WS_CLOSE_CONNECTION_LIMIT = 4429
WS_CLOSE_UNAVAILABLE = 4503

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_OPCODE_CONTINUATION = 0x0
_OPCODE_TEXT = 0x1
_OPCODE_BINARY = 0x2
_OPCODE_CLOSE = 0x8
_OPCODE_PING = 0x9
_OPCODE_PONG = 0xA
_RESERVED_CLOSE_CODES = frozenset((1005, 1006, 1015))
_MAX_MESSAGE_BYTES = 64 * 1024 * 1024
_MAX_HANDSHAKE_BYTES = 64 * 1024
_HINT_FIELDS = {"schema_version", "event_id", "event_type", "app",
                "conversation_id", "seq", "created_at"}
_VALID_HINT_EVENT_TYPES = frozenset(("message.created.v1", "message.redacted.v1"))
_LOWER_UUID_RE = re.compile(r"\A[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\Z")
_APP_RE = re.compile(r"\A[A-Za-z0-9._-]{1,128}\Z")
_CREATED_AT_RE = re.compile(r"\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z\Z")
_MAX_INT64 = (1 << 63) - 1


def _strict_json_object(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"duplicate JSON key: {key}")
        out[key] = value
    return out

def _parse_timestamp(value):
    """Parse a server UTC RFC 3339 timestamp; None when absent or malformed."""
    if not isinstance(value, str):
        return None
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


Frame = collections.namedtuple("Frame", ("fin", "opcode", "payload"))


class MessagingError(Exception):
    def __init__(self, status, code):
        super().__init__(f"Messaging HTTP {status}: {code}")
        self.status = status
        self.code = code


class CursorExpiredError(MessagingError):
    """Durable consumer cursor fell behind retained event history (410)."""


class LeaseLostError(MessagingError):
    """Delivery lease was lost or its token did not match (409)."""


class NotQuarantinedError(MessagingError):
    """Requeue requires a delivery currently in quarantine (409)."""


KNOWN_DURABLE_EVENT_TYPES = frozenset({
    "message.created.v1",
    "message.redacted.v1",
    "conversation.deleted.v1",
    "member.added.v1",
    "member.removed.v1",
})


def dedupe_deliveries(deliveries, is_seen):
    """Split a leased batch into (fresh, duplicate) by durable event_id.

    `is_seen(event_id)` is backed by the consumer's own durable processed-event
    table. Callers process `fresh` transactionally while recording
    `(subscription_id, event_id)` and still ACK `duplicate` deliveries so replays
    advance the subscription cursor without re-running side effects.
    """
    fresh = []
    duplicate = []
    seen_here = set()
    for delivery in deliveries:
        event_id = delivery.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            raise ValueError("delivery missing valid event_id")
        if event_id in seen_here or is_seen(event_id):
            duplicate.append(delivery)
        else:
            seen_here.add(event_id)
            fresh.append(delivery)
    return fresh, duplicate


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Client:
    def __init__(self, base_url, token_provider):
        self.base = base_url.rstrip("/")
        self.token = token_provider
        self.http = build_opener(NoRedirect())

    def request(self, method, path, data=None, token=None):
        credential = self.token() if token is None else token
        headers = {"Authorization": "Bearer " + credential, "Content-Type": "application/json"}
        body = None if data is None else json.dumps(data).encode()
        req = Request(self.base + path, body, headers, method=method)
        try:
            with self.http.open(req, timeout=10) as reply:
                return json.load(reply) if reply.status != 204 else None
        except HTTPError as error:
            with error:
                try:
                    code = json.load(error)["error"]
                except (KeyError, ValueError, TypeError):
                    code = "http_error"
            if error.code == 410 and code == "cursor_expired":
                raise CursorExpiredError(error.code, code) from error
            if error.code == 409 and code == "lease_lost":
                raise LeaseLostError(error.code, code) from error
            if error.code == 409 and code == "not_quarantined":
                raise NotQuarantinedError(error.code, code) from error
            raise MessagingError(error.code, code) from error

    def provision(self, kind, members, visibility="private", admission="managed", client_key=None):
        # Group member dicts may carry an optional "role" ("member" or "manager");
        # direct members must stay strict {"kind", "sub"} principals.
        body = dict(kind=kind, members=members, visibility=visibility, admission=admission)
        if client_key is not None:
            # Omitted keeps the keyless F0/F1.1 payload; an explicit "" is sent
            # so the server rejects it with 400 invalid_request.
            body["client_key"] = client_key
        return self.request("POST", "/v1/conversations", body)["id"]

    def discover(self, limit=50, cursor=None, admission=None):
        params = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        if admission is not None:
            params["admission"] = admission
        return self.request("GET", "/v1/discover/conversations?" + urlencode(params))

    def join(self, room):
        return self.request("POST", self.path(room) + "/join")

    def leave(self, room):
        return self.request("POST", self.path(room) + "/leave")

    def remove_member(self, room, *, kind, sub):
        return self.request("POST", self.path(room) + "/members/remove", {"kind": kind, "sub": sub})

    def set_member_role(self, room, *, kind, sub, role):
        return self.request("POST", self.path(room) + "/members/role",
                            {"kind": kind, "sub": sub, "role": role})

    def create_invitation(self, room, *, kind, sub, ttl_seconds=None):
        body = {"kind": kind, "sub": sub}
        if ttl_seconds is not None:
            # An explicit 0 is transmitted so the server rejects it; only None
            # means "use the server default".
            body["ttl_seconds"] = ttl_seconds
        return self.request("POST", self.path(room) + "/invitations", body)

    def list_room_invitations(self, room, limit=50, cursor=None):
        params = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        return self.request("GET", self.path(room) + "/invitations?" + urlencode(params))

    def revoke_invitation(self, room, invite_id):
        # 204 is idempotent for terminal invitations; never auto-retry an
        # uncertain response or treat 409 invite_accepted as revocation.
        return self.request("POST", self.path(room) + "/invitations/" +
                            quote(invite_id, safe="") + "/revoke")

    def list_invitations(self, limit=50, cursor=None):
        params = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        return self.request("GET", "/v1/invitations?" + urlencode(params))

    def accept_invitation(self, invite_id):
        # Replay is 200 only while the accepted invitee remains a member; never
        # auto-retry an uncertain accept.
        return self.request("POST", "/v1/invitations/" + quote(invite_id, safe="") + "/accept")

    def decline_invitation(self, invite_id):
        # 204 is idempotent only for a still-declined invitation; never auto-retry
        # an uncertain decline.
        return self.request("POST", "/v1/invitations/" + quote(invite_id, safe="") + "/decline")

    @staticmethod
    def path(room):
        return "/v1/conversations/" + quote(room, safe="")

    def send(self, room, key, text, *, reply_to_seq=None, mentions=None, metadata=None):
        body = {"client_key": key, "text": text}
        # Only None omits a field; empty or invalid values travel as-is so the
        # server stays the single validator.
        if reply_to_seq is not None:
            body["reply_to_seq"] = reply_to_seq
        if mentions is not None:
            body["mentions"] = mentions
        if metadata is not None:
            body["metadata"] = metadata
        return self.request("POST", self.path(room) + "/messages", body)

    def history_page(self, room, *, after=None, before=None, limit=50):
        """One ascending page: {"messages": [...], "last_seq": int}.

        With neither after nor before this is the latest (tail) page.
        """
        params = {"limit": limit}
        if after is not None:
            params["after"] = after
        if before is not None:
            params["before"] = before
        return self.request("GET", self.path(room) + "/messages?" + urlencode(params))

    def history(self, room, after=0, limit=50):
        return self.history_page(room, after=after, limit=limit)["messages"]

    def list_conversations(self, limit=50, cursor=None, kind=None):
        params = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        if kind is not None:
            params["kind"] = kind
        return self.request("GET", "/v1/conversations?" + urlencode(params))

    def delete_group(self, room):
        # Irreversible; never auto-retry an uncertain response (a repeat is 404).
        return self.request("POST", self.path(room) + "/delete")

    def list_members(self, room, limit=50, cursor=None):
        params = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        return self.request("GET", self.path(room) + "/members?" + urlencode(params))

    def add_member(self, room, *, kind, sub, role=None):
        body = {"kind": kind, "sub": sub}
        if role is not None:
            body["role"] = role
        return self.request("POST", self.path(room) + "/members/add", body)

    def mark_read(self, room, seq):
        return self.request("POST", self.path(room) + "/read", {"seq": seq})

    def redact_message(self, room, seq):
        # Never auto-retry an uncertain recall; the caller decides.
        return self.request("POST", self.path(room) + "/messages/" +
                            quote(str(seq), safe="") + "/redact")

    # -- durable subscriptions (Schema v6, agent events:consume) -----------

    @staticmethod
    def subscription_path(sub_id):
        return "/v1/subscriptions/" + quote(sub_id, safe="")

    def create_subscription(self, token, name=None, scope_kind=None, event_types=None,
                            start_mode=None, max_attempts=None,
                            default_visibility_ms=None):
        body = {}
        if name is not None:
            body["name"] = name
        if scope_kind is not None:
            body["scope_kind"] = scope_kind
        if event_types is not None:
            body["event_types"] = event_types
        if start_mode is not None:
            body["start_mode"] = start_mode
        if max_attempts is not None:
            body["max_attempts"] = max_attempts
        if default_visibility_ms is not None:
            body["default_visibility_ms"] = default_visibility_ms
        return self.request("POST", "/v1/subscriptions", body, token=token)

    def list_subscriptions(self, token):
        return self.request("GET", "/v1/subscriptions", token=token)

    def get_subscription(self, token, sub_id):
        return self.request("GET", self.subscription_path(sub_id), token=token)

    def delete_subscription(self, token, sub_id):
        # Empty-body POST; 204 deletes the subscription and all deliveries.
        return self.request("POST", self.subscription_path(sub_id) + "/delete",
                            token=token)

    def lease_deliveries(self, token, sub_id, limit=None, visibility_ms=None):
        body = {}
        if limit is not None:
            body["limit"] = limit
        if visibility_ms is not None:
            body["visibility_ms"] = visibility_ms
        # Never auto-retry an uncertain lease: a timed-out response may already
        # have materialized and leased deliveries under a new token.
        return self.request("POST", self.subscription_path(sub_id) + "/lease",
                            body, token=token)

    def ack_deliveries(self, token, sub_id, items):
        return self.request("POST", self.subscription_path(sub_id) + "/ack",
                            {"items": items}, token=token)

    def nack_delivery(self, token, sub_id, event_id, lease_token, action=None,
                      retry_after_ms=None, error_code=None):
        body = {"event_id": event_id, "lease_token": lease_token}
        if action is not None:
            body["action"] = action
        if retry_after_ms is not None:
            body["retry_after_ms"] = retry_after_ms
        if error_code is not None:
            body["error_code"] = error_code
        return self.request("POST", self.subscription_path(sub_id) + "/nack",
                            body, token=token)

    def extend_delivery(self, token, sub_id, event_id, lease_token,
                        visibility_ms=None):
        body = {"event_id": event_id, "lease_token": lease_token}
        if visibility_ms is not None:
            body["visibility_ms"] = visibility_ms
        return self.request("POST", self.subscription_path(sub_id) + "/extend",
                            body, token=token)

    def list_quarantine(self, token, sub_id, limit=None, cursor=None):
        params = {}
        if limit is not None:
            params["limit"] = limit
        if cursor is not None:
            params["cursor"] = cursor
        path = self.subscription_path(sub_id) + "/quarantine"
        if params:
            path += "?" + urlencode(params)
        return self.request("GET", path, token=token)

    def requeue_delivery(self, token, sub_id, event_id):
        # Empty-body POST; 204 requeues a quarantined delivery as pending.
        return self.request("POST", self.subscription_path(sub_id) + "/quarantine/" +
                            quote(event_id, safe="") + "/requeue", token=token)

    def reset_subscription(self, token, sub_id, start_mode):
        return self.request("POST", self.subscription_path(sub_id) + "/reset",
                            {"start_mode": start_mode}, token=token)


def _parse_disposition(value):
    if value is None or value == "ack":
        return "ack", {}
    if isinstance(value, str):
        if value in ("retry", "quarantine"):
            return value, {}
        raise ValueError(f"unknown delivery disposition: {value}")
    if isinstance(value, (tuple, list)):
        if not value:
            raise ValueError("empty delivery disposition")
        action = value[0]
        if action == "ack":
            return "ack", {}
        if action == "retry":
            kwargs = {}
            if len(value) > 1 and value[1] is not None:
                kwargs["retry_after_ms"] = value[1]
            if len(value) > 2 and value[2] is not None:
                kwargs["error_code"] = value[2]
            return "retry", kwargs
        if action == "quarantine":
            kwargs = {}
            if len(value) > 1 and value[1] is not None:
                kwargs["error_code"] = value[1]
            return "quarantine", kwargs
        raise ValueError(f"unknown delivery disposition: {action}")
    if isinstance(value, dict):
        parsed_action, parsed_kwargs = _parse_disposition(value.get("action", "ack"))
        if parsed_action == "ack":
            return "ack", {}
        if value.get("retry_after_ms") is not None:
            parsed_kwargs["retry_after_ms"] = value["retry_after_ms"]
        if value.get("error_code") is not None:
            parsed_kwargs["error_code"] = value["error_code"]
        return parsed_action, parsed_kwargs
    raise ValueError("invalid delivery disposition")


def _resolve_dispositions(result, known):
    known_ids = {delivery["event_id"] for delivery in known}
    if result is None:
        return {delivery["event_id"]: "ack" for delivery in known}
    if isinstance(result, dict):
        if (result and not any(key in known_ids for key in result)
                and set(result) <= {"action", "retry_after_ms", "error_code"}):
            return {delivery["event_id"]: result for delivery in known}
        unknown_keys = [key for key in result if key not in known_ids]
        if unknown_keys:
            raise ValueError(
                f"unknown event_id in dispositions: {unknown_keys[0]}")
        return result
    if isinstance(result, (list, tuple)):
        entries = list(result)
        if entries and all(isinstance(entry, dict) and "event_id" in entry
                           for entry in entries):
            mapping = {}
            for entry in entries:
                event_id = entry["event_id"]
                if event_id not in known_ids:
                    raise ValueError(
                        f"unknown event_id in dispositions: {event_id}")
                if event_id in mapping:
                    raise ValueError(
                        f"duplicate event_id in dispositions: {event_id}")
                if "disposition" in entry:
                    mapping[event_id] = entry["disposition"]
                else:
                    item = dict(entry)
                    item.pop("event_id")
                    mapping[event_id] = item
            return mapping
        if entries and all(
                isinstance(entry, (tuple, list)) and len(entry) == 2
                and isinstance(entry[0], str)
                and entry[0] not in ("ack", "retry", "quarantine")
                for entry in entries):
            mapping = {}
            for event_id, disp in entries:
                if event_id not in known_ids:
                    raise ValueError(
                        f"unknown event_id in dispositions: {event_id}")
                if event_id in mapping:
                    raise ValueError(
                        f"duplicate event_id in dispositions: {event_id}")
                mapping[event_id] = disp
            return mapping
        if len(entries) != len(known):
            raise ValueError("disposition list length does not match batch")
        return {delivery["event_id"]: value
                for delivery, value in zip(known, entries)}
    raise ValueError("invalid on_batch dispositions result")


class DurableConsumer:
    """Synchronous durable-subscription runner for one agent subscription.

    `on_batch(known_deliveries)` processes a leased batch and may return None
    (ACK every known delivery) or per-event dispositions (`"ack"`, `"retry"`,
    `"quarantine"`, `("retry", retry_after_ms, error_code)` or
    `("quarantine", error_code)`). Unknown event types are passed to
    `on_unknown_event` when configured and ACKed without entering `on_batch`.

    `run_once()` never retries an uncertain `lease_deliveries` call and never
    swallows `CursorExpiredError`. `run_forever()` propagates
    `CursorExpiredError` fail-closed (it never auto-resets a subscription) and
    wakes immediately from its poll wait on `stop()`.
    `token_provider()` is called for each outbound operation (`lease`,
    `extend`, `ack`, `nack`) so short-lived credentials can rotate mid-batch;
    `token_provider` must be thread-safe when `heartbeat_interval` is enabled.
    """

    def __init__(self, client, subscription_id, token_provider, on_batch, *,
                 limit=10, visibility_ms=None, poll_interval=0.5,
                 heartbeat_interval=None, ack_retry_delay=0.05,
                 known_event_types=KNOWN_DURABLE_EVENT_TYPES,
                 on_unknown_event=None, on_error=None):
        self.client = client
        self.subscription_id = subscription_id
        self.token_provider = token_provider
        self.on_batch = on_batch
        self.limit = int(limit)
        self.visibility_ms = visibility_ms
        self.poll_interval = float(poll_interval)
        self.heartbeat_interval = (
            None if heartbeat_interval is None else float(heartbeat_interval))
        self.ack_retry_delay = float(ack_retry_delay)
        self.known_event_types = frozenset(known_event_types)
        self.on_unknown_event = on_unknown_event
        self.on_error = on_error
        self._stop_event = threading.Event()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.stop()
        return False

    def stop(self):
        self._stop_event.set()

    @staticmethod
    def _is_transient_ack_error(error):
        if isinstance(error, MessagingError):
            return error.status == 503
        return isinstance(error, OSError)

    def _ack_with_retry(self, items):
        attempts = 0
        while True:
            try:
                return self.client.ack_deliveries(
                    self.token_provider(), self.subscription_id, items)
            except Exception as error:
                if attempts >= 2 or not self._is_transient_ack_error(error):
                    raise
                if self.ack_retry_delay > 0:
                    delay = self.ack_retry_delay * (2 ** attempts)
                    self._stop_event.wait(delay)
                attempts += 1

    def _heartbeat_loop(self, targets, stop_event):
        active = list(targets)
        while active and not stop_event.wait(self.heartbeat_interval):
            remaining = []
            for event_id, lease_token in active:
                if stop_event.is_set():
                    return
                try:
                    self.client.extend_delivery(
                        self.token_provider(), self.subscription_id,
                        event_id, lease_token,
                        visibility_ms=self.visibility_ms)
                    remaining.append((event_id, lease_token))
                except LeaseLostError:
                    # Drop leases already lost instead of hammering 409.
                    continue
                except Exception:
                    # Keep transient failures active for the next tick.
                    remaining.append((event_id, lease_token))
            active = remaining

    def _nack_known(self, known, action="retry"):
        for delivery in known:
            try:
                self.client.nack_delivery(
                    self.token_provider(), self.subscription_id,
                    delivery["event_id"], delivery["lease_token"],
                    action=action)
            except Exception:
                pass

    def run_once(self):
        lease = self.client.lease_deliveries(
            self.token_provider(), self.subscription_id,
            limit=self.limit, visibility_ms=self.visibility_ms)
        deliveries = list(lease.get("deliveries") or [])
        known = []
        unknown = []
        for delivery in deliveries:
            if delivery.get("event_type") in self.known_event_types:
                known.append(delivery)
            else:
                unknown.append(delivery)

        dispositions = None
        heartbeat_stop = threading.Event()
        heartbeat_thread = None
        heartbeat_targets = tuple(
            (delivery["event_id"], delivery["lease_token"])
            for delivery in known
        )
        try:
            for delivery in unknown:
                if self.on_unknown_event is not None:
                    self.on_unknown_event(delivery)
            if (heartbeat_targets and self.heartbeat_interval is not None
                    and self.heartbeat_interval > 0):
                heartbeat_thread = threading.Thread(
                    target=self._heartbeat_loop,
                    args=(heartbeat_targets, heartbeat_stop),
                    name="durable-consumer-heartbeat",
                    daemon=True)
                heartbeat_thread.start()
            try:
                if known:
                    dispositions = self.on_batch(list(known))
            finally:
                heartbeat_stop.set()
                if heartbeat_thread is not None:
                    heartbeat_thread.join()
        except BaseException:
            self._nack_known(known, action="retry")
            raise

        try:
            raw_dispositions = _resolve_dispositions(dispositions, known)
            ack_ids = set()
            unknown_ids = {delivery["event_id"] for delivery in unknown}
            nack_specs = []
            for delivery in known:
                event_id = delivery["event_id"]
                action, kwargs = _parse_disposition(
                    raw_dispositions.get(event_id, "ack"))
                if action == "ack":
                    ack_ids.add(event_id)
                else:
                    nack_specs.append((delivery, action, kwargs))
        except BaseException:
            self._nack_known(known, action="retry")
            raise

        ack_items = [
            {"event_id": delivery["event_id"],
             "lease_token": delivery["lease_token"]}
            for delivery in deliveries
            if (delivery["event_id"] in ack_ids
                or delivery["event_id"] in unknown_ids)
        ]
        ack_seq = lease.get("ack_seq")
        acked_count = 0
        lease_lost_count = 0
        if ack_items:
            ack_response = self._ack_with_retry(ack_items)
            if isinstance(ack_response, dict):
                results = ack_response.get("results")
                if isinstance(results, list):
                    for item in results:
                        if not isinstance(item, dict):
                            continue
                        status = item.get("status")
                        if status in ("acked", "already_acked"):
                            acked_count += 1
                        elif status == "lease_lost":
                            lease_lost_count += 1
                else:
                    acked_count = len(ack_items)
                if "ack_seq" in ack_response:
                    ack_seq = ack_response["ack_seq"]
            else:
                acked_count = len(ack_items)

        nacked_count = 0
        for delivery, action, kwargs in nack_specs:
            try:
                response = self.client.nack_delivery(
                    self.token_provider(), self.subscription_id,
                    delivery["event_id"], delivery["lease_token"],
                    action=action, **kwargs)
            except LeaseLostError:
                lease_lost_count += 1
                continue
            nacked_count += 1
            if isinstance(response, dict) and "ack_seq" in response:
                ack_seq = response["ack_seq"]

        return {
            "leased": len(deliveries),
            "acked": acked_count,
            "nacked": nacked_count,
            "lease_lost": lease_lost_count,
            "unknown": len(unknown),
            "has_more": bool(lease.get("has_more")),
            "ack_seq": ack_seq,
        }

    def run_forever(self):
        while not self._stop_event.is_set():
            try:
                summary = self.run_once()
            except CursorExpiredError:
                raise
            except Exception as error:
                if self.on_error is None:
                    raise
                self.on_error(error)
                self._stop_event.wait(self.poll_interval)
                continue
            if summary["leased"] > 0 or summary["has_more"]:
                continue
            self._stop_event.wait(self.poll_interval)


class WebSocketError(Exception):
    """Transport, upgrade or RFC 6455 protocol failure."""

    def __init__(self, message, *, status=None, headers=None, body=None):
        super().__init__(message)
        self.status = status
        self.headers = headers if headers is not None else {}
        self.body = body


class WebSocketClosed(WebSocketError):
    """The peer sent an RFC 6455 Close frame."""

    def __init__(self, code, reason="", *, status=None, headers=None, body=None):
        super().__init__(f"websocket closed: {code} {reason}".strip(),
                         status=status, headers=headers, body=body)
        self.code = code
        self.reason = reason


class SyncGapError(Exception):
    """Canonical history is not contiguous with the local cursor."""


def _host_header(host, port, default_port):
    literal = f"[{host}]" if ":" in host else host
    return literal if port == default_port else f"{literal}:{port}"


def _parse_response(head):
    lines = head.decode("iso-8859-1").split("\r\n")
    if not lines or not lines[0]:
        raise WebSocketError("empty HTTP upgrade response")
    parts = lines[0].split(" ", 2)
    if len(parts) < 2 or not parts[1].isdigit():
        raise WebSocketError("malformed HTTP status line")
    version, status = parts[0], int(parts[1])
    headers = {}
    for line in lines[1:]:
        if not line:
            continue
        name, separator, value = line.partition(":")
        if not separator:
            raise WebSocketError("malformed HTTP upgrade header")
        headers[name.strip().lower()] = value.strip()
    return version, status, headers


class WebSocketConnection:
    """Minimal client-side RFC 6455 connection over a plain or TLS socket."""

    @classmethod
    def connect(cls, url, *, headers=None, origin=None, timeout=10.0,
                rcvbuf=None, ssl_context=None, auto_pong=True):
        parts = urlsplit(url)
        if parts.scheme not in ("ws", "wss"):
            raise WebSocketError("websocket URL must use ws:// or wss://")
        if not parts.hostname:
            raise WebSocketError("websocket URL has no host")
        host = parts.hostname
        secure = parts.scheme == "wss"
        port = parts.port or (443 if secure else 80)
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        elif "?" in url.split("#", 1)[0]:
            # Preserve a bare trailing "?"; the edge rejects every query,
            # including an empty one, with 400 invalid_request.
            path += "?"

        sock = None
        last_error = None
        try:
            addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except OSError as error:
            raise WebSocketError(f"websocket connect failed: {error}") from error
        for family, socktype, proto, _, address in addresses:
            try:
                candidate = socket.socket(family, socktype, proto)
            except OSError as error:
                last_error = error
                continue
            try:
                # Set the receive window before connect so a deterministic
                # slow-consumer test can shrink it before the handshake.
                if rcvbuf is not None:
                    candidate.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(rcvbuf))
                candidate.settimeout(timeout)
                candidate.connect(address)
            except OSError as error:
                last_error = error
                candidate.close()
                continue
            sock = candidate
            break
        if sock is None:
            raise WebSocketError(f"websocket connect failed: {last_error}") from last_error

        try:
            if secure:
                context = ssl_context if ssl_context is not None else ssl.create_default_context()
                sock = context.wrap_socket(sock, server_hostname=host)

            key = base64.b64encode(os.urandom(16)).decode("ascii")
            request = {
                "Host": _host_header(host, port, 443 if secure else 80),
                "Upgrade": "websocket",
                "Connection": "Upgrade",
                "Sec-WebSocket-Key": key,
                "Sec-WebSocket-Version": "13",
            }
            if origin is not None:
                request["Origin"] = origin
            if headers:
                request.update({str(name): str(value) for name, value in dict(headers).items()})
            raw = f"GET {path} HTTP/1.1\r\n"
            raw += "".join(f"{name}: {value}\r\n" for name, value in request.items())
            raw += "\r\n"
            sock.sendall(raw.encode("iso-8859-1"))

            collected = bytearray()
            while b"\r\n\r\n" not in collected:
                chunk = sock.recv(4096)
                if not chunk:
                    raise WebSocketError("connection closed during websocket handshake")
                collected.extend(chunk)
                if len(collected) > _MAX_HANDSHAKE_BYTES:
                    raise WebSocketError("websocket handshake response too large")
            head, _, remainder = bytes(collected).partition(b"\r\n\r\n")
            version, status, response_headers = _parse_response(head)
            if version != "HTTP/1.1" or status != 101:
                body = _read_error_body(sock, response_headers, remainder, timeout)
                raise WebSocketError(f"websocket upgrade failed: HTTP {status}",
                                     status=status, headers=response_headers, body=body)

            upgrade_hdr = response_headers.get("upgrade", "").strip().lower()
            conn_tokens = {tok.strip().lower() for tok in response_headers.get("connection", "").split(",") if tok.strip()}
            if upgrade_hdr != "websocket" or "upgrade" not in conn_tokens:
                raise WebSocketError("missing Upgrade or Connection header in 101 response")

            expected = base64.b64encode(
                hashlib.sha1((key + _WS_GUID).encode("ascii")).digest()).decode("ascii")
            if response_headers.get("sec-websocket-accept") != expected:
                raise WebSocketError("invalid Sec-WebSocket-Accept")

            sock.settimeout(None)
            return cls(sock, url=url, response_headers=response_headers,
                       buffered=remainder, auto_pong=auto_pong)
        except WebSocketError:
            try:
                sock.close()
            except OSError:
                pass
            raise
        except OSError as error:
            try:
                sock.close()
            except OSError:
                pass
            raise WebSocketError(f"websocket handshake failed: {error}") from error
        except BaseException:
            try:
                sock.close()
            except OSError:
                pass
            raise

    def __init__(self, sock, *, url=None, response_headers=None, buffered=b"",
                 auto_pong=True):
        self._sock = sock
        self._raw_sock = sock
        self.url = url
        self.response_headers = response_headers or {}
        self._recv_buffer = bytearray(buffered or b"")
        self._frag_opcode = None
        self._frag_payload = bytearray()
        self._write_lock = threading.Lock()
        self._closed = False
        self._close_sent = False
        self._close_received = False
        self.auto_pong = auto_pong

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    # -- outbound frames -------------------------------------------------

    @staticmethod
    def _encode_frame(opcode, payload, fin=True):
        payload = bytes(payload)
        if opcode & 0x8 and len(payload) > 125:
            raise ValueError("control frame payload exceeds 125 bytes")
        first = (0x80 if fin else 0x00) | (opcode & 0x0F)
        length = len(payload)
        if length < 126:
            header = bytes((first, 0x80 | length))
        elif length < 65536:
            header = bytes((first, 0x80 | 126)) + struct.pack("!H", length)
        else:
            header = bytes((first, 0x80 | 127)) + struct.pack("!Q", length)
        mask = os.urandom(4)
        masked = bytes(byte ^ mask[index & 3] for index, byte in enumerate(payload))
        return header + mask + masked

    def send_raw_frame(self, opcode, payload=b"", fin=True):
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        frame = self._encode_frame(opcode, payload, fin)
        with self._write_lock:
            sock = self._sock
            if self._closed or sock is None:
                raise WebSocketError("websocket is closed")
            try:
                sock.sendall(frame)
            except OSError as error:
                raise WebSocketError(f"websocket send failed: {error}") from error

    def send_text(self, text):
        self.send_raw_frame(_OPCODE_TEXT, text.encode("utf-8"))

    def send_binary(self, data):
        self.send_raw_frame(_OPCODE_BINARY, data)

    def send_ping(self, payload=b""):
        self.send_raw_frame(_OPCODE_PING, payload)

    def send_pong(self, payload=b""):
        self.send_raw_frame(_OPCODE_PONG, payload)

    def close(self, code=WS_CLOSE_NORMAL, reason=""):
        reason_bytes = reason.encode("utf-8") if isinstance(reason, str) else bytes(reason)
        if len(reason_bytes) > 123:
            raise ValueError("close reason exceeds 123 bytes")
        if code is not None:
            code_int = int(code)
            if code_int < 1000 or code_int >= 5000 or code_int in _RESERVED_CLOSE_CODES:
                raise ValueError(f"invalid wire close code: {code_int}")
            payload = struct.pack("!H", code_int) + reason_bytes
        else:
            if reason_bytes:
                raise ValueError("close reason requires a close code")
            payload = b""
        # Bounded acquisition avoids hanging forever if another thread is stuck
        # in sendall() on a stalled TCP socket; tearing down _raw_sock wakes both
        # without clearing _sock out from under an active _write_lock holder.
        acquired = self._write_lock.acquire(timeout=0.2)
        if acquired:
            try:
                sock = self._sock
                self._sock = None
                self._raw_sock = None
                was_closed = self._closed
                self._closed = True
                if not was_closed and sock is not None:
                    self._close_sent = True
                    try:
                        # Best-effort Close frame without mutating shared
                        # settimeout() on SSL sockets or blocking on a full buffer.
                        if not isinstance(sock, ssl.SSLSocket):
                            _, writable, _ = select.select([], [sock], [], 0.1)
                            if writable:
                                sock.send(self._encode_frame(_OPCODE_CLOSE, payload),
                                          getattr(socket, "MSG_DONTWAIT", 0))
                        else:
                            sock.settimeout(0.2)
                            sock.sendall(self._encode_frame(_OPCODE_CLOSE, payload))
                    except (OSError, ValueError):
                        pass
            finally:
                self._write_lock.release()
        else:
            self._closed = True
            sock = self._raw_sock
            self._raw_sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    # -- inbound frames --------------------------------------------------

    def _ensure_buffered(self, size, deadline):
        while len(self._recv_buffer) < size:
            sock = self._sock
            if sock is None:
                raise WebSocketError("websocket is closed")
            try:
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("websocket receive timed out")
                    sock.settimeout(remaining)
                else:
                    sock.settimeout(None)
                chunk = sock.recv(65536)
            except TimeoutError:
                if deadline is not None and time.monotonic() >= deadline:
                    raise
                continue
            except OSError as error:
                raise WebSocketError(f"websocket receive failed: {error}") from error
            if not chunk:
                raise WebSocketError("connection closed unexpectedly")
            self._recv_buffer.extend(chunk)

    def recv_raw_frame(self, timeout=None):
        """Return the next wire frame without fragment assembly or control handling."""
        deadline = None if timeout is None else time.monotonic() + timeout
        self._ensure_buffered(2, deadline)
        first, second = self._recv_buffer[0], self._recv_buffer[1]
        fin = bool(first & 0x80)
        opcode = first & 0x0F
        if first & 0x70:
            self._abort("websocket frame uses reserved bits")
        if second & 0x80:
            self._abort("server frames must not be masked")
        length = second & 0x7F
        if opcode not in (_OPCODE_CONTINUATION, _OPCODE_TEXT, _OPCODE_BINARY,
                          _OPCODE_CLOSE, _OPCODE_PING, _OPCODE_PONG):
            self._abort(f"unknown websocket opcode {opcode}")
        if opcode & 0x8 and (not fin or length > 125):
            self._abort("invalid websocket control frame")
        header_len = 2
        if length == 126:
            header_len = 4
            self._ensure_buffered(header_len, deadline)
            length = struct.unpack("!H", self._recv_buffer[2:4])[0]
        elif length == 127:
            header_len = 10
            self._ensure_buffered(header_len, deadline)
            length = struct.unpack("!Q", self._recv_buffer[2:10])[0]
            if length & (1 << 63):
                self._abort("invalid 64-bit websocket frame length")
        if length > _MAX_MESSAGE_BYTES:
            self._abort("websocket frame exceeds the message limit")
        total = header_len + length
        self._ensure_buffered(total, deadline)
        payload = bytes(self._recv_buffer[header_len:total]) if length else b""
        del self._recv_buffer[:total]
        return Frame(fin, opcode, payload)

    def recv_frame(self, timeout=None):
        """Return the next complete data message, handling control frames."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise TimeoutError("websocket receive timed out")
            frame = self.recv_raw_frame(remaining)
            if frame.opcode == _OPCODE_CLOSE:
                self._handle_close(frame.payload)
            if frame.opcode == _OPCODE_PING:
                if self.auto_pong:
                    self.send_pong(frame.payload)
                continue
            if frame.opcode == _OPCODE_PONG:
                continue
            if frame.opcode in (_OPCODE_TEXT, _OPCODE_BINARY):
                if self._frag_opcode is not None:
                    self._abort("new data frame during a fragmented message")
                if frame.fin:
                    return frame
                if len(frame.payload) > _MAX_MESSAGE_BYTES:
                    self._abort("websocket message exceeds the message limit")
                self._frag_opcode = frame.opcode
                self._frag_payload = bytearray(frame.payload)
            elif frame.opcode == _OPCODE_CONTINUATION:
                if self._frag_opcode is None:
                    self._abort("unexpected continuation frame")
                if len(self._frag_payload) + len(frame.payload) > _MAX_MESSAGE_BYTES:
                    self._frag_opcode = None
                    self._frag_payload = bytearray()
                    self._abort("websocket message exceeds the message limit")
                self._frag_payload.extend(frame.payload)
                if frame.fin:
                    opcode = self._frag_opcode
                    assembled = bytes(self._frag_payload)
                    self._frag_opcode = None
                    self._frag_payload = bytearray()
                    return Frame(True, opcode, assembled)

    def recv_text(self, timeout=None):
        frame = self.recv_frame(timeout)
        if frame.opcode != _OPCODE_TEXT:
            raise WebSocketError("expected a websocket text frame")
        try:
            return frame.payload.decode("utf-8")
        except UnicodeDecodeError as error:
            raise WebSocketError("websocket text frame is not valid UTF-8") from error

    def _handle_close(self, payload):
        if len(payload) == 1:
            self._abort("invalid websocket close payload")
        code = 1005
        reason = ""
        if payload:
            code = struct.unpack("!H", payload[:2])[0]
            try:
                reason = payload[2:].decode("utf-8")
            except UnicodeDecodeError:
                self._abort("invalid UTF-8 in websocket close reason")
        self._close_received = True
        was_closed = self._closed
        if not payload:
            reply_code = WS_CLOSE_NORMAL
            reply_reason = ""
        elif code < 1000 or code >= 5000 or code in _RESERVED_CLOSE_CODES:
            reply_code = 1002
            reply_reason = ""
        else:
            reply_code = code
            reply_reason = reason if len(reason.encode("utf-8")) <= 123 else ""
        self.close(code=reply_code, reason=reply_reason)
        if was_closed:
            self._shutdown_socket()
        raise WebSocketClosed(code, reason)

    def _abort(self, message):
        try:
            if not self._closed:
                self.close(1002, "protocol error")
        except (OSError, ValueError, WebSocketError):
            pass
        raise WebSocketError(message)

    def _shutdown_socket(self):
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass


def _read_error_body(sock, headers, remainder, timeout):
    """Read a bounded upgrade-error body; never let a keep-alive stall the caller."""
    amount = 0
    try:
        amount = int(headers.get("content-length", "0"))
    except ValueError:
        amount = 0
    amount = max(0, min(amount, 1024 * 1024))
    body = bytearray(remainder[:amount]) if amount else bytearray(remainder[:1024 * 1024])
    if amount and len(body) >= amount:
        return bytes(body[:amount])
    try:
        sock.settimeout(min(timeout, 1.0) if timeout else 1.0)
        while (len(body) < amount) if amount else (len(body) < _MAX_HANDSHAKE_BYTES):
            chunk = sock.recv(4096)
            if not chunk:
                break
            body.extend(chunk)
    except OSError:
        pass
    return bytes(body[:amount] if amount else body)


class LiveSubscription:
    """One authenticated `(app, conversation)` socket; hints only, never bodies."""

    def __init__(self, connection, conversation_id=None):
        self.ws = connection
        self.connection = connection
        self.conversation_id = (
            conversation_id.lower() if isinstance(conversation_id, str) else None
        )

    @classmethod
    def open(cls, ws_url, credential, conversation_id, *, origin=None,
             timeout=10.0, rcvbuf=None, auto_pong=True):
        ws = WebSocketConnection.connect(
            ws_url, origin=origin, timeout=timeout, rcvbuf=rcvbuf,
            auto_pong=auto_pong)
        subscription = cls(ws, conversation_id=conversation_id)
        try:
            frame = json.dumps({"type": "auth", "credential": credential,
                                "conversation_id": conversation_id},
                               separators=(",", ":"))
            ws.send_text(frame)
            while True:
                try:
                    raw = ws.recv_text(timeout=timeout)
                except TimeoutError as error:
                    raise WebSocketError("websocket ready timed out") from error
                try:
                    data = json.loads(raw, object_pairs_hook=_strict_json_object)
                except ValueError as error:
                    raise WebSocketError("server sent invalid JSON before ready") from error
                if not isinstance(data, dict):
                    raise WebSocketError("server sent a non-object frame before ready")
                kind = data.get("type")
                if kind == "ready":
                    if set(data) != {"type"}:
                        raise WebSocketError("malformed ready frame")
                    return subscription
                if kind == "hint":
                    raise WebSocketError("server sent a hint before ready")
                raise WebSocketError("unexpected server frame before ready")
        except BaseException:
            ws.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def recv_hint(self, timeout=None):
        raw = self.ws.recv_text(timeout)
        try:
            data = json.loads(raw, object_pairs_hook=_strict_json_object)
        except ValueError as error:
            raise WebSocketError("server sent invalid hint JSON") from error
        if not isinstance(data, dict) or set(data) != {"type", "hint"} or data.get("type") != "hint":
            raise WebSocketError("unexpected server frame type")
        hint = data.get("hint")
        if not isinstance(hint, dict) or set(hint) != _HINT_FIELDS:
            raise WebSocketError("malformed hint frame")
        if (not isinstance(hint["schema_version"], int)
                or isinstance(hint["schema_version"], bool)
                or hint["schema_version"] != 1):
            raise WebSocketError("unsupported hint schema_version")
        if (not isinstance(hint["event_id"], str)
                or not _LOWER_UUID_RE.match(hint["event_id"])):
            raise WebSocketError("malformed hint event_id")
        if (not isinstance(hint["event_type"], str)
                or hint["event_type"] not in _VALID_HINT_EVENT_TYPES):
            raise WebSocketError("unsupported hint event_type")
        if not isinstance(hint["app"], str) or not _APP_RE.match(hint["app"]):
            raise WebSocketError("malformed hint app")
        if (not isinstance(hint["conversation_id"], str)
                or not _LOWER_UUID_RE.match(hint["conversation_id"])):
            raise WebSocketError("malformed hint conversation_id")
        if (self.conversation_id is not None
                and hint["conversation_id"] != self.conversation_id):
            raise WebSocketError("hint conversation_id mismatch")
        if (not isinstance(hint["created_at"], str)
                or not _CREATED_AT_RE.match(hint["created_at"])):
            raise WebSocketError("malformed hint created_at")
        try:
            datetime.strptime(hint["created_at"], "%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError as error:
            raise WebSocketError("invalid hint created_at") from error
        if (not isinstance(hint["seq"], int) or isinstance(hint["seq"], bool)
                or hint["seq"] < 1 or hint["seq"] > _MAX_INT64):
            raise WebSocketError("malformed hint seq")
        return hint

    def close(self, code=WS_CLOSE_NORMAL, reason=""):
        self.ws.close(code, reason)


class RoomSyncer:
    """Client-owned reconnect and contiguous history catch-up for one room.

    on_message receives each seq once, in order, before the cursor advances.
    on_redaction receives the tombstone when an already-delivered seq is
    recalled; the entry in messages is replaced in place and the cursor never
    moves back. A callback that raises leaves its work pending for retry.

    A recall leaves no seq gap and its hint can be lost, so after a reconnect
    the syncer refetches cached messages younger than the heal window, measured
    back from the newest message known when the stream was lost. The window
    uses server timestamps only; the `now` clock is accepted but not consulted.

    HTTP 404 unavailable from history (deleted room or lost membership) is
    terminal: the socket is closed and waits raise instead of reconnecting.
    """

    def __init__(self, http_client, ws_url, conversation_id, *, token_provider=None,
                 cursor=0, page_limit=50, origin=None, on_message=None,
                 backoff_base=0.1, backoff_max=2.0, max_empty_retries=3,
                 timeout=10.0, on_redaction=None,
                 redaction_heal_window_seconds=35.0, now=None,
                 empty_retry_delay=0.05):
        self.http = http_client
        self.ws_url = ws_url
        self.conversation_id = conversation_id
        self.token_provider = token_provider if token_provider is not None else http_client.token
        self.cursor = int(cursor)
        self.page_limit = int(page_limit)
        self.origin = origin
        self.on_message = on_message
        self.backoff_base = float(backoff_base)
        self.backoff_max = float(backoff_max)
        self.max_empty_retries = int(max_empty_retries)
        self.timeout = float(timeout)
        self.on_redaction = on_redaction
        self.redaction_heal_window_seconds = float(redaction_heal_window_seconds)
        self.empty_retry_delay = float(empty_retry_delay)

        self.messages = []
        self.pending_redactions = set()
        self._by_seq = {}  # seq -> index in messages
        self._unheld_redactions = set()  # recalled seqs at or below the start cursor
        self._newest_created_at = None
        self._heal_due = False
        self._heal_anchor = None
        self._catchup_due = False
        self.seen_event_ids = set()
        self._event_order = collections.deque()
        self._event_capacity = 256
        self.seen_message_ids = set()
        self.pending_sender_acks = {}
        self.max_hint_seq = self.cursor

        self._state_lock = threading.RLock()
        self._cond = threading.Condition(self._state_lock)
        self._sync_lock = threading.RLock()
        self._ws = None
        self._reader_thread = None
        self._reader_stop = None
        self._active_token = None
        self._expired_token = None
        self._terminal = None
        self._conn_gen = 0
        self._delivering = False
        self._stopping = False
        self._started = False

    # -- lifecycle -------------------------------------------------------

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.close()
        return False

    def start(self):
        with self._sync_lock:
            if self._stopping:
                raise WebSocketError("room syncer is closed")
            self._open_connection(renew=False)
            try:
                self.catch_up()
            except BaseException:
                self.close()
                raise
            return self

    def connect_and_sync(self):
        return self.start()

    def close(self):
        with self._sync_lock:
            with self._cond:
                self._stopping = True
                self._cond.notify_all()
            self._stop_reader()

    # -- WebSocket reader ------------------------------------------------

    def _open_connection(self, *, renew, timeout=None):
        token = self.token_provider()
        with self._cond:
            expired = self._expired_token
        if renew and expired is not None and token == expired:
            error = WebSocketClosed(WS_CLOSE_AUTH_FAILED, "authentication failed")
            error.stale_token = True
            raise error
        self._stop_reader()
        connect_timeout = self.timeout if timeout is None else min(self.timeout, timeout)
        try:
            ws = LiveSubscription.open(
                self.ws_url, token, self.conversation_id, origin=self.origin,
                timeout=connect_timeout)
        except WebSocketClosed as error:
            with self._cond:
                if error.code == WS_CLOSE_AUTH_FAILED:
                    self._expired_token = token
                    self._active_token = token
                    self._terminal = error
                    self._cond.notify_all()
                elif not self._retryable(error, True):
                    self._terminal = error
                    self._cond.notify_all()
            raise
        with self._cond:
            self._ws = ws
            self._active_token = token
            self._terminal = None
            self._conn_gen += 1
            self._started = True
            self._catchup_due = True
            if self.cursor > 0:
                self._heal_due = True
                self._note_heal_anchor_locked(self._newest_created_at)
            if self.cursor > 0 or self._conn_gen > 1:
                # A sender ACK buffered before this stream was up may predate a
                # recall whose hint was lost; canonical history replaces it.
                self.pending_sender_acks.clear()
            stop = threading.Event()
            self._reader_stop = stop
            reader = threading.Thread(
                target=self._read_hints, args=(ws, stop),
                name="room-syncer-reader", daemon=True)
            self._reader_thread = reader
        reader.start()

    def _stop_reader(self):
        with self._cond:
            ws, stop, reader = self._ws, self._reader_stop, self._reader_thread
            self._ws = None
            self._reader_stop = None
            self._reader_thread = None
        if stop is not None:
            stop.set()
        if ws is not None:
            try:
                ws.close()
            except (OSError, WebSocketError):
                pass
        if reader is not None and reader is not threading.current_thread():
            reader.join(timeout=5.0)
        with self._cond:
            self._cond.notify_all()

    def _read_hints(self, ws, stop):
        try:
            while not stop.is_set():
                try:
                    hint = ws.recv_hint()
                except TimeoutError:
                    continue
                except WebSocketClosed as error:
                    self._record_terminal(ws, stop, error)
                    return
                except WebSocketError as error:
                    self._record_terminal(ws, stop, error)
                    return
                except OSError as error:
                    self._record_terminal(ws, stop, WebSocketError(str(error)))
                    return
                self._on_hint(hint)
        except BaseException as error:  # malformed hint or unexpected reader failure
            self._record_terminal(ws, stop, WebSocketError(f"room syncer reader failed: {error}"))

    def _record_terminal(self, ws, stop, error):
        with self._cond:
            if self._ws is ws and not stop.is_set() and not self._stopping:
                if isinstance(error, WebSocketClosed) and error.code == WS_CLOSE_AUTH_FAILED:
                    self._expired_token = self._active_token
                if self._terminal is None:
                    self._terminal = error
                # Anchor now: messages learned after the loss (sender ACKs)
                # must not shrink the window healed on reconnect.
                self._note_heal_anchor_locked(self._newest_created_at)
                self._cond.notify_all()

    def _fail_terminal(self, error):
        with self._cond:
            self._terminal = error
            self._cond.notify_all()
        self._stop_reader()

    def _note_heal_anchor_locked(self, anchor):
        if anchor is not None and (self._heal_anchor is None or anchor < self._heal_anchor):
            self._heal_anchor = anchor

    def _on_hint(self, hint):
        event_id = hint.get("event_id")
        seq = hint.get("seq")
        if not isinstance(event_id, str) or not event_id:
            raise WebSocketError("hint has no event_id")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            raise WebSocketError("hint has no positive seq")
        event_type = hint.get("event_type", "message.created.v1")
        if not isinstance(event_type, str) or event_type not in _VALID_HINT_EVENT_TYPES:
            raise WebSocketError("unsupported hint event_type")
        with self._cond:
            if event_id in self.seen_event_ids:
                return False
            self._remember_event_locked(event_id)
            if seq > self.max_hint_seq:
                self.max_hint_seq = seq
            if event_type == "message.redacted.v1":
                # Matters at any seq: a delivered message changes in place, and
                # an in-flight history read may still hold the old body.
                self.pending_redactions.add(seq)
                self._cond.notify_all()
            elif seq > self.cursor:
                self._cond.notify_all()
            return True

    def _remember_event_locked(self, event_id):
        if len(self._event_order) >= self._event_capacity:
            oldest = self._event_order.popleft()
            self.seen_event_ids.discard(oldest)
        self._event_order.append(event_id)
        self.seen_event_ids.add(event_id)

    # -- catch-up --------------------------------------------------------

    def catch_up(self):
        with self._sync_lock:
            self._check_not_delivering()
            self._heal_recent_redactions()
            self._catch_up_forward()
            self._sync_redactions()

    def sync_pending(self):
        """Apply whatever hints and reconnects have queued, without waiting."""
        with self._sync_lock:
            self._check_not_delivering()
            with self._cond:
                forward = (self._heal_due or self._catchup_due
                           or self.max_hint_seq > self.cursor)
            if forward:
                self.catch_up()
            else:
                self._sync_redactions()

    def _check_not_delivering(self):
        if self._delivering:
            raise RuntimeError("reentrant RoomSyncer call from a delivery callback")

    def _catch_up_forward(self):
        retries = 0
        while True:
            before = self.cursor
            page = self._history_page()
            if not page:
                with self._cond:
                    hint_ahead = self.max_hint_seq > self.cursor
                    if not hint_ahead:
                        self._catchup_due = False
                        return
                if retries >= self.max_empty_retries:
                    with self._cond:
                        cursor, high = self.cursor, self.max_hint_seq
                    raise SyncGapError(
                        f"history stayed empty below hint seq {high} "
                        f"after {retries} retries (cursor {cursor})")
                retries += 1
                time.sleep(self.empty_retry_delay)
                continue
            self._supersede_sender_acks(page)
            for message in page:
                self._apply_history_message(message)
            with self._cond:
                hint_ahead = self.max_hint_seq > self.cursor
                if len(page) < self.page_limit and not hint_ahead:
                    self._catchup_due = False
                    return
            if self.cursor > before:
                retries = 0
                continue
            # A repeating page with no new seq cannot eventually satisfy
            # the observed hint high-water mark.
            if retries >= self.max_empty_retries:
                with self._cond:
                    cursor, high = self.cursor, self.max_hint_seq
                raise SyncGapError(
                    f"history stalled below hint seq {high} "
                    f"after {retries} retries (cursor {cursor})")
            retries += 1
            time.sleep(self.empty_retry_delay)

    def _supersede_sender_acks(self, page):
        # A buffered ACK is committed as soon as its predecessor is, so swap in
        # the canonical copy (possibly a tombstone) before applying the page.
        with self._cond:
            for message in page:
                seq = self._message_seq(message)
                if seq in self.pending_sender_acks:
                    self.pending_sender_acks[seq] = message

    def _history_page(self, after=None, limit=None):
        if after is None:
            with self._cond:
                after = self.cursor
        if limit is None:
            limit = self.page_limit
        try:
            page = self.http.history(self.conversation_id, after=after, limit=limit)
        except MessagingError as error:
            if error.status == 404 and error.code == "unavailable":
                self._fail_terminal(error)
            raise
        if isinstance(page, dict):
            if "messages" not in page:
                raise SyncGapError("history did not return a message list")
            page = page["messages"]
        if page is None:
            return []
        if not isinstance(page, list):
            raise SyncGapError("history did not return a message list")
        return page

    @staticmethod
    def _message_seq(message):
        if not isinstance(message, dict):
            raise SyncGapError("history contained a non-object message")
        seq = message.get("seq")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            raise SyncGapError("history message has no positive seq")
        return seq

    def _apply_history_message(self, message):
        seq = self._message_seq(message)
        with self._cond:
            if seq <= self.cursor:
                return False
            if seq != self.cursor + 1:
                raise SyncGapError(
                    f"history gap: cursor {self.cursor}, received seq {seq}")
        return self._apply_contiguous(message)

    def _apply_contiguous(self, message):
        """Deliver and advance one contiguous message at a time.

        on_message runs before advancing cursor or popping buffered sender ACKs
        so a callback failure never skips or loses an undelivered sequence.
        """
        advanced = self._commit_one(message)
        if not advanced:
            return False
        while True:
            with self._cond:
                pending = self.pending_sender_acks.get(self.cursor + 1)
            if pending is None:
                break
            self._commit_one(pending, pop_pending=True)
        return True

    def _commit_one(self, message, *, pop_pending=False):
        seq = self._message_seq(message)
        message_id = message.get("id")
        with self._cond:
            if seq <= self.cursor:
                self.pending_sender_acks.pop(seq, None)
                return False
            if seq != self.cursor + 1:
                return False
            if isinstance(message_id, str) and message_id in self.seen_message_ids:
                self.pending_sender_acks.pop(seq, None)
                return False
        self._deliver(self.on_message, message)
        with self._cond:
            if seq != self.cursor + 1:
                return False
            if isinstance(message_id, str):
                if message_id in self.seen_message_ids:
                    self.pending_sender_acks.pop(seq, None)
                    return False
                self.seen_message_ids.add(message_id)
            self._by_seq[seq] = len(self.messages)
            self.messages.append(message)
            self.cursor = seq
            # Always discard any buffered sender ACK for a sequence that just committed.
            self.pending_sender_acks.pop(seq, None)
            # A live copy keeps its pending recall: this history read may have
            # started before the redaction committed.
            is_redacted = bool(message.get("redacted_at"))
            if is_redacted:
                self.pending_redactions.discard(seq)
            created_at = _parse_timestamp(message.get("created_at"))
            if created_at is not None:
                if (self._newest_created_at is None
                        or created_at > self._newest_created_at):
                    self._newest_created_at = created_at
                if not is_redacted and (self._terminal is not None or not self._started):
                    self._note_heal_anchor_locked(created_at)
            self._cond.notify_all()
        return True

    def _deliver(self, callback, message):
        if callback is None:
            return
        self._delivering = True
        try:
            callback(message)
        finally:
            self._delivering = False

    # -- redaction -------------------------------------------------------

    def _is_redacted_locked(self, seq):
        if seq > self.cursor:
            return False
        index = self._by_seq.get(seq)
        if index is None:
            return seq in self._unheld_redactions
        return bool(self.messages[index].get("redacted_at"))

    def _sync_redactions(self):
        """Apply hinted recalls at or below the cursor, lowest seq first."""
        while True:
            with self._cond:
                seq = min((s for s in self.pending_redactions if s <= self.cursor),
                          default=None)
                if seq is None:
                    return
                if self._is_redacted_locked(seq):
                    self.pending_redactions.discard(seq)
                    continue
            self._apply_redaction(self._fetch_tombstone(seq))

    def _fetch_tombstone(self, seq):
        for attempt in range(self.max_empty_retries + 1):
            if attempt:
                time.sleep(self.empty_retry_delay)
            page = self._history_page(after=seq - 1, limit=1)
            if page and self._message_seq(page[0]) == seq and bool(page[0].get("redacted_at")):
                return page[0]
        raise SyncGapError(
            f"history did not show the redaction of seq {seq} "
            f"after {self.max_empty_retries} retries")

    def _apply_redaction(self, tombstone):
        seq = self._message_seq(tombstone)
        with self._cond:
            if seq > self.cursor:
                return False
            if self._is_redacted_locked(seq):
                self.pending_redactions.discard(seq)
                return False
        # Deliver before mutating so a callback failure stays retryable.
        self._deliver(self.on_redaction, tombstone)
        with self._cond:
            index = self._by_seq.get(seq)
            if index is None:
                self._unheld_redactions.add(seq)
            else:
                self.messages[index] = tombstone
            self.pending_redactions.discard(seq)
            self._cond.notify_all()
        return True

    def _heal_recent_redactions(self):
        """Once per new stream, recover recalls whose hints were never received."""
        with self._cond:
            if not self._heal_due:
                return
            anchor = self._heal_anchor or self._newest_created_at
            self._heal_due = False
            # Keep the older anchor if the new stream is already lost again.
            if self._terminal is None:
                self._heal_anchor = None
        if anchor is None:
            return
        try:
            self._refetch_since(
                anchor - timedelta(seconds=self.redaction_heal_window_seconds))
        except BaseException:
            with self._cond:
                self._heal_due = True
                self._note_heal_anchor_locked(anchor)
            raise

    def _refetch_since(self, cutoff):
        with self._cond:
            recent = []
            for seq, index in self._by_seq.items():
                message = self.messages[index]
                created_at = _parse_timestamp(message.get("created_at"))
                if (not bool(message.get("redacted_at")) and created_at is not None
                        and created_at >= cutoff):
                    recent.append(seq)
        if not recent:
            return
        target = max(recent)
        probe = min(recent) - 1
        while probe < target:
            page = self._history_page(after=probe, limit=self.page_limit)
            for message in page:
                seq = self._message_seq(message)
                if seq > target:
                    return  # forward catch-up owns everything past the cursor
                if seq <= probe:
                    raise SyncGapError("history did not advance during redaction healing")
                if bool(message.get("redacted_at")):
                    self._apply_redaction(message)
                probe = seq
            if len(page) < self.page_limit:
                return

    # -- sender ACK ------------------------------------------------------

    def record_sent_message(self, message):
        seq = self._message_seq(message)
        with self._sync_lock:
            self._check_not_delivering()
            with self._cond:
                if seq <= self.cursor:
                    self.pending_sender_acks.pop(seq, None)
                    return False
                immediate = seq == self.cursor + 1
                if not immediate:
                    # A concurrent sender may own the missing seq; never jump.
                    self.pending_sender_acks[seq] = message
            if immediate:
                return self._apply_contiguous(message)
            self.catch_up()
            with self._cond:
                pending = seq in self.pending_sender_acks
            return not pending

    # -- public wait helpers ---------------------------------------------

    def wait_for_seq(self, target_seq, timeout=10.0, reconnect=True):
        target = int(target_seq)
        self._wait_until(lambda: self.cursor >= target, f"seq {target}",
                         timeout, reconnect)

    def wait_for_redaction(self, seq, timeout=5.0, reconnect=True):
        """Wait until seq is delivered and shows as a tombstone."""
        target = int(seq)
        self._wait_until(lambda: self._is_redacted_locked(target),
                         f"redaction of seq {target}", timeout, reconnect)

    def _redaction_ready_locked(self):
        return any(seq <= self.cursor for seq in self.pending_redactions)

    def _work_pending_locked(self):
        return (self._heal_due or self._catchup_due
                or self.max_hint_seq > self.cursor
                or self._redaction_ready_locked())

    def _flush_redactions(self):
        """Apply already-hinted recalls before a satisfied wait returns."""
        with self._cond:
            if not self._redaction_ready_locked():
                return  # never contend for the sync lock without work
        with self._sync_lock:
            with self._cond:
                blocked = (self._stopping
                           or isinstance(self._terminal, MessagingError))
            if self._delivering or blocked:
                return
            self._sync_redactions()

    def _wait_until(self, done, what, timeout, reconnect):
        """Drive sync and reconnects until done() (evaluated under _cond) is true."""
        deadline = time.monotonic() + float(timeout)
        with self._sync_lock:
            with self._cond:
                satisfied = done()
            if satisfied:
                self._flush_redactions()
                return
            self._check_not_delivering()
            if not self._started and not self._stopping:
                try:
                    self.start()
                except WebSocketError as error:
                    if not self._retryable(error, reconnect):
                        raise
                    with self._cond:
                        if self._terminal is None:
                            self._terminal = error
                        self._cond.notify_all()
        attempt = 0
        worked = False
        while True:
            terminal = None
            conn_gen = 0
            with self._cond:
                while True:
                    satisfied = done()
                    if satisfied:
                        break
                    if self._stopping:
                        raise WebSocketError("room syncer is closed")
                    terminal = self._terminal
                    conn_gen = self._conn_gen
                    if terminal is not None:
                        break
                    remaining = deadline - time.monotonic()
                    pending = self._work_pending_locked()
                    # A busy room must not keep an expired wait working forever.
                    if pending and (remaining > 0 or not worked):
                        break
                    if remaining <= 0:
                        raise TimeoutError(
                            f"timed out waiting for {what} "
                            f"(cursor {self.cursor})")
                    # Do not hold the sync lock while parked: close() and a
                    # new catch-up must stay able to make progress.
                    self._cond.wait(remaining)

            if satisfied:
                self._flush_redactions()
                return
            if terminal is None:
                with self._sync_lock:
                    with self._cond:
                        ready = not done() and self._work_pending_locked()
                    if ready:
                        self.sync_pending()
                        worked = True
                continue
            if not self._retryable(terminal, reconnect):
                raise terminal

            reconnected = False
            while True:
                cap = min(self.backoff_max,
                          self.backoff_base * (2 ** min(attempt, 30)))
                delay = random.uniform(cap / 2.0, cap)
                remaining = deadline - time.monotonic()
                if remaining <= 0 or delay >= remaining:
                    if remaining > 0:
                        time.sleep(remaining)
                    raise TimeoutError(
                        f"timed out reconnecting for {what}")
                time.sleep(delay)
                attempt += 1
                with self._sync_lock:
                    if self._stopping:
                        raise WebSocketError("room syncer is closed")
                    with self._cond:
                        if (done() or self._conn_gen != conn_gen
                                or self._terminal is not terminal):
                            break
                    open_budget = deadline - time.monotonic()
                    if open_budget <= 0:
                        raise TimeoutError(
                            f"timed out reconnecting for {what}")
                    try:
                        self._open_connection(renew=True, timeout=open_budget)
                        reconnected = True
                    except WebSocketClosed as error:
                        if self._stopping:
                            raise WebSocketError("room syncer is closed")
                        if not self._retryable(error, reconnect):
                            raise
                        if getattr(error, "stale_token", False):
                            raise
                    except (WebSocketError, TimeoutError):
                        if self._stopping:
                            raise WebSocketError("room syncer is closed")
                        if time.monotonic() >= deadline:
                            raise TimeoutError(
                                f"timed out reconnecting for {what}")
                    if reconnected:
                        # Always, even if the target is already met: every new
                        # stream owes a catch-up and a redaction heal.
                        self.catch_up()
                        break
            attempt = 0

    @staticmethod
    def _retryable(error, reconnect):
        if not reconnect or isinstance(error, MessagingError):
            return False
        if isinstance(error, WebSocketClosed):
            return error.code in (WS_CLOSE_AUTH_FAILED, WS_CLOSE_SERVICE_RESTART,
                                  WS_CLOSE_SLOW_CONSUMER, WS_CLOSE_CONNECTION_LIMIT,
                                  WS_CLOSE_UNAVAILABLE)
        return True
