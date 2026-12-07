#!/usr/bin/env python3
"""Provision or tear down a named disposable Freestyle Free lab via API v5."""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import ipaddress
import json
import os
import re
import secrets
import stat
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

API = "https://api.freestyle.sh"
SMALL = "freestyle/ubuntu-sm"
ROLES = {
    "probe": {"api": (SMALL, 10), "generator": (SMALL, 14)},
    "cluster": {"api": (SMALL, 10), "edge": (SMALL, 11), "postgres": ("freestyle/ubuntu", 12),
                "redis": (SMALL, 13), "generator": (SMALL, 14)},
}
CLUSTER_RULES = (("api", "edge", 8092), ("api", "postgres", 5432), ("edge", "postgres", 5432),
                 ("api", "redis", 6379), ("edge", "redis", 6379))
PREFIX = re.compile(r"f32-[a-z0-9]{12}")
TRANSIENT_STATUSES = {429, 500, 502, 503, 504}


class APIError(Exception):
    def __init__(self, method, path, status, code):
        # The operation path can contain a private resource ID. Omit its tail.
        super().__init__(f"Freestyle {method} {path.split('/')[2]}: HTTP {status} {code}")
        self.status = status


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Freestyle:
    def __init__(self, key_file):
        info = key_file.stat()
        if info.st_uid != os.getuid() or not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise ValueError("key file must be a private regular file owned by the controller user")
        self.key = key_file.read_text().strip()
        if not self.key or any(c.isspace() for c in self.key):
            raise ValueError("expected a single Freestyle account API key")
        self.opener = build_opener(NoRedirect())

    def call(self, method, path, data=None, timeout=45, retries=None):
        safe = method == "GET" or (
            method == "PUT" and path.endswith("/fs/write") and data and data.get("sha256")
        )
        # exec-await uses POST even for a read-only command. Only its caller
        # can opt such a poll into retries. Resource creation is never replayed.
        poll = method == "POST" and path.endswith("/exec-await") and retries is not None
        limit = min(3, max(0, retries if retries is not None else 3)) if safe or poll else 0
        for attempt in range(limit + 1):
            try:
                return self.request(method, path, data, timeout)
            except APIError as exc:
                if attempt == limit or exc.status not in TRANSIENT_STATUSES:
                    raise
            except (OSError, http.client.HTTPException):
                if attempt == limit:
                    raise
            time.sleep(2 ** attempt)

    def request(self, method, path, data, timeout):
        body = json.dumps(data).encode() if data is not None else None
        headers = {"Authorization": "Bearer " + self.key, "Content-Type": "application/json"}
        req = Request(API + path, data=body, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=timeout) as reply:
                result = reply.read()
                return json.loads(result) if result else None
        except HTTPError as exc:
            try:
                error_code = json.load(exc).get("code", "")
            except (ValueError, AttributeError):
                error_code = ""
            code = error_code if isinstance(error_code, str) and re.fullmatch("[A-Z_]{1,50}", error_code) else ""
            raise APIError(method, path, exc.code, code) from None


def save(path, state):
    target = path.with_name(path.name + "-" + secrets.token_hex(4)) if path.exists() else path
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            os.fchmod(fd, 0o600)
            json.dump(state, out, indent=2, sort_keys=True)
        if target != path:
            target.replace(path)
    except BaseException:
        target.unlink(missing_ok=True)
        raise


def load(path):
    state = json.loads(path.read_bytes())
    if not PREFIX.fullmatch(state["prefix"]) or state["mode"] not in ROLES:
        raise ValueError("expected a Freestyle F3.2 lab journal")
    for role, vm in state["vms"].items():
        if role not in ROLES[state["mode"]] or vm["slug"] != f"{state['prefix']}-{role}":
            raise ValueError("unexpected guest in lab journal")
    return state


def plan(mode, cidr, seconds):
    subnet = ipaddress.IPv4Network(cidr)
    if not subnet.is_private or subnet.prefixlen != 24:
        raise ValueError("lab needs a private IPv4 /24")
    ceiling = 900 if mode == "probe" else 14400
    if not 60 <= seconds <= ceiling:
        raise ValueError(f"runtime must be between 60 and {ceiling} seconds")
    guests = {}
    for role, (snapshot, index) in ROLES[mode].items():
        guests[role] = {"snapshot": snapshot, "private_ipv4": str(subnet[index]),
                        "vcpu": 2 if snapshot == SMALL else 4, "memory_gib": 4 if snapshot == SMALL else 8}
    cpu = sum(g["vcpu"] for g in guests.values())
    ram = sum(g["memory_gib"] for g in guests.values())
    return {"mode": mode, "cidr": str(subnet), "guest_specs": guests, "run_seconds": seconds,
            "max_cluster_vcpu_hours": cpu * seconds / 3600,
            "max_cluster_gib_hours": ram * seconds / 3600}


def create(api, journal, allocation):
    if journal.exists():
        raise ValueError("journal already exists")
    inventory = api.call("GET", "/v5/vms")
    if inventory["totalCount"] + len(allocation["guest_specs"]) > 10:
        raise ValueError("requested guests exceed the documented Free workspace limit")
    prefix = "f32-" + secrets.token_hex(6)
    state = {**allocation, "prefix": prefix, "vms": {}, "rules": {}, "vpc": None, "tls": None}
    save(journal, state)
    # An interrupted request is recorded before sending so teardown can
    # account for resources that were created before the response was lost.
    state["vpc"] = {"slug": prefix, "id": None}
    save(journal, state)
    state["vpc"]["id"] = api.call("POST", "/v5/vpcs", {"slug": prefix, "cidr": state["cidr"]})["id"]
    save(journal, state)
    for role, guest in state["guest_specs"].items():
        slug = f"{prefix}-{role}"
        state["vms"][role] = {"slug": slug, "id": None}
        save(journal, state)
        ports = ((80, "tcp"), (443, "tcp"), (53, "udp"), (53, "tcp"))
        firewall = {"rules": [{"action": "allow", "source": {},
                                "destination": {"public": True, "port": port, "protocol": proto}}
                               for port, proto in ports]}
        response = api.call("POST", "/v5/vms", {
            "slug": slug, "snapshotId": guest["snapshot"], "firewall": firewall,
            "networks": [{"vpc": state["vpc"]["id"], "ipv4": guest["private_ipv4"], "ipv6": False}],
            "maxRunTotalSeconds": state["run_seconds"],
            "ttlSeconds": state["run_seconds"] + 1800,
            "metadata": {"lab": prefix, "role": role},
        })
        state["vms"][role].update(id=response["id"], resources=response["resources"], state=response["state"])
        save(journal, state)
    connections = (("generator", "api", 18080),) if state["mode"] == "probe" else CLUSTER_RULES
    for source, destination, port in connections:
        description = f"{prefix}:{source}:{destination}:{port}"
        state["rules"][description] = None
        save(journal, state)
        response = api.call("POST", "/v5/firewall/rules", {
            "action": "allow", "source": {"vmId": state["vms"][source]["id"]},
            "destination": {"vmId": state["vms"][destination]["id"], "port": port, "protocol": "tcp"},
            "description": description,
        })
        state["rules"][description] = response["id"]
        save(journal, state)
    return {role: {"state": vm["state"], "resources": vm["resources"]} for role, vm in state["vms"].items()}


def publish_route(api, journal, state, port):
    if state["tls"] is not None:
        raise ValueError("journal already has a TLS route attempt")
    domain = state["prefix"] + ".style.dev"
    state["tls"] = {"domain": domain, "id": None}
    save(journal, state)
    response = api.call("POST", "/v5/tls", {
        "action": "allow", "protocol": "http", "domain": domain,
        "source": {"public": True}, "destination": {"vmId": state["vms"]["api"]["id"], "port": port},
    })
    state["tls"]["id"] = response["id"]
    save(journal, state)
    return {"tls_route": "created"}


def teardown(api, state):
    def delete_one(path):
        try:
            api.call("DELETE", path)
        except APIError as exc:
            if exc.status != 404:
                raise

    if state["tls"]:
        rules = api.call("GET", "/v5/tls")["rules"]
        for rule in rules:
            if rule["domain"] == state["tls"]["domain"] and (
                rule["id"] == state["tls"]["id"] or
                rule["destination"].get("vmId") == state["vms"]["api"]["id"]
            ):
                delete_one("/v5/tls/" + rule["id"])
    for rule in api.call("GET", "/v5/firewall/rules")["rules"]:
        if rule.get("description") in state["rules"]:
            delete_one("/v5/firewall/rules/" + rule["id"])
    for role, saved_vm in state["vms"].items():
        slug = saved_vm["slug"]
        try:
            vm = api.call("GET", "/v5/vms/" + slug)
        except APIError as exc:
            if exc.status == 404:
                continue
            raise
        if vm.get("metadata", {}).get("lab") != state["prefix"] or vm["metadata"].get("role") != role:
            raise ValueError("VM metadata does not match the lab journal")
        delete_one("/v5/vms/" + vm["id"])
    if state["vpc"]:
        vpc_path = "/v5/vpcs/" + (state["vpc"]["id"] or state["vpc"]["slug"])
        for attempt in range(5):
            try:
                delete_one(vpc_path)
                break
            except APIError as exc:
                # Guest deletion can return before the VPC attachment is released.
                if exc.status != 409 or attempt == 4:
                    raise
                time.sleep(2)
    return {"teardown": "completed"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("plan", "create"):
        p = commands.add_parser(action)
        p.add_argument("--mode", choices=ROLES, required=True)
        p.add_argument("--cidr", default="10.66.32.0/24")
        p.add_argument("--seconds", type=int, required=True)
        if action == "create":
            p.add_argument("--free-plan-confirmed", action="store_true", required=True)
    commands.add_parser("inventory")
    commands.add_parser("down")
    route = commands.add_parser("route")
    route.add_argument("--port", type=int, required=True)
    for action in ("exec", "upload"):
        p = commands.add_parser(action)
        p.add_argument("--role", required=True)
        p.add_argument("--file", type=Path, required=True)
        if action == "upload":
            p.add_argument("--destination", required=True)
    for action, p in commands.choices.items():
        if action != "plan":
            p.add_argument("--key-file", type=Path, required=True)
        if action not in ("plan", "inventory"):
            p.add_argument("--journal", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.action in ("plan", "create"):
            allocation = plan(args.mode, args.cidr, args.seconds)
        if args.action == "plan":
            result = allocation
        else:
            api = Freestyle(args.key_file)
            if args.action == "inventory":
                result = {name: api.call("GET", path)["totalCount"]
                          for name, path in (("vms", "/v5/vms"), ("vpcs", "/v5/vpcs"), ("tls", "/v5/tls"))}
            elif args.action == "create":
                result = create(api, args.journal, allocation)
            else:
                state = load(args.journal)
                if args.action == "down":
                    result = teardown(api, state)
                elif args.action == "route":
                    result = publish_route(api, args.journal, state, args.port)
                else:
                    vm = state["vms"][args.role]["id"]
                    payload = args.file.read_bytes()
                    if args.action == "upload":
                        api.call("PUT", f"/v5/vms/{vm}/fs/write", {
                            "path": args.destination, "content": base64.b64encode(payload).decode(),
                            "encoding": "base64", "mode": 384, "sha256": hashlib.sha256(payload).hexdigest(),
                        }, timeout=120)
                        result = {"upload": "completed"}
                    else:
                        result = api.call("POST", f"/v5/vms/{vm}/exec-await", {
                            "command": "bash -s", "stdin": base64.b64encode(payload).decode(), "timeoutMs": 295000,
                        }, timeout=301)
        print(json.dumps(result, indent=2, sort_keys=True))
        return (result.get("statusCode") or 0) if args.action == "exec" else 0
    except (APIError, ValueError) as exc:
        parser.exit(1, f"{exc}\n" if type(exc) in (APIError, ValueError) else "invalid response\n")
    except (KeyError, OSError, http.client.HTTPException) as exc:
        parser.exit(1, f"Freestyle action failed ({type(exc).__name__})\n")


if __name__ == "__main__":
    sys.exit(main())
