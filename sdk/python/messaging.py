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

    def provision(self, kind, members, visibility="private", admission="managed"):
        # Group member dicts may carry an optional "role" ("member" or "manager");
        # direct members must stay strict {"kind", "sub"} principals.
        return self.request("POST", "/v1/conversations", dict(
            kind=kind, members=members, visibility=visibility, admission=admission))["id"]

    def join(self, room):
        return self.request("POST", self.path(room) + "/join")

    def leave(self, room):
        return self.request("POST", self.path(room) + "/leave")

    def remove_member(self, room, *, kind, sub):
        return self.request("POST", self.path(room) + "/members/remove", {"kind": kind, "sub": sub})

    def set_member_role(self, room, *, kind, sub, role):
        return self.request("POST", self.path(room) + "/members/role",
                            {"kind": kind, "sub": sub, "role": role})

    @staticmethod
    def path(room):
        return "/v1/conversations/" + quote(room, safe="")

    def send(self, room, key, text):
        return self.request("POST", self.path(room) + "/messages", {"client_key": key, "text": text})

    def history(self, room, after=0, limit=50):
        query = urlencode(dict(after=after, limit=limit))
        return self.request("GET", self.path(room) + "/messages?" + query)["messages"]
