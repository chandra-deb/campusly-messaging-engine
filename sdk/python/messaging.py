"""Synchronous v1 reference client. Obtain a messaging token for each request."""
import json
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler


class MessagingError(Exception):
    def __init__(self, status, code):
        super().__init__(f"Messaging HTTP {status}: {code}")
        self.status = status
        self.code = code


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Client:
    def __init__(self, base_url, token_provider):
        self.base = base_url.rstrip("/")
        self.token = token_provider
        self.http = build_opener(NoRedirect())

    def request(self, method, path, data=None):
        headers = {"Authorization": "Bearer " + self.token(), "Content-Type": "application/json"}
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

    def send(self, room, key, text):
        return self.request("POST", self.path(room) + "/messages", {"client_key": key, "text": text})

    def history(self, room, after=0, limit=50):
        query = urlencode(dict(after=after, limit=limit))
        return self.request("GET", self.path(room) + "/messages?" + query)["messages"]
