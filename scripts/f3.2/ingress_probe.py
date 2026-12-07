#!/usr/bin/env python3
"""Check TCP, verified TLS, authenticated HTTP and one WebSocket frame."""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import secrets
import socket
import ssl
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

WS_MAGIC = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
FRAME = bytes((0x81, 2)) + b"ok"


def challenge(key):
    return base64.b64encode(hashlib.sha1(key + WS_MAGIC).digest())


def serve(port, token):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def do_GET(self):
            self.close_connection = True
            if not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + token):
                self.send_error(401)
            elif self.path == "/probe":
                self.send_response(200)
                self.send_header("Connection", "close")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")
            elif self.path == "/v1/ws":
                nonce = self.headers.get("Sec-WebSocket-Key", "")
                if self.headers.get("Upgrade", "").lower() != "websocket" or not nonce:
                    self.send_error(400)
                    return
                self.send_response_only(101)
                self.send_header("Upgrade", "websocket")
                self.send_header("Connection", "Upgrade")
                self.send_header("Sec-WebSocket-Accept", challenge(nonce.encode()).decode())
                self.end_headers()
                self.wfile.write(FRAME)
                self.wfile.flush()
            else:
                self.send_error(404)

    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


def sample(host, port, mode, token, timeout, idx, family):
    row = {"sample": idx, "path": mode, "started_unix_ns": time.time_ns()}
    stage = "dns"
    context = ssl.create_default_context() if mode != "private" else None
    try:
        start = time.monotonic_ns()
        candidates = socket.getaddrinfo(host, port, family=family, type=socket.SOCK_STREAM)
        row["dns_ns"] = time.monotonic_ns() - start
        family, kind, protocol, _, addr = candidates[0]
        row["address_family"] = "ipv4" if family == socket.AF_INET else "ipv6"
        with socket.socket(family, kind, protocol) as raw:
            raw.settimeout(timeout)
            stage = "tcp"
            start = time.monotonic_ns()
            raw.connect(addr)
            row["connect_ns"] = time.monotonic_ns() - start
            if context:
                stage = "tls"
                start = time.monotonic_ns()
                tls = context.wrap_socket(raw, server_hostname=host)
                with tls:
                    row["tls_ns"] = time.monotonic_ns() - start
                    row["tls_version"] = tls.version()
                    stage = "http_response"
                    exchange(tls, host, token, mode, row)
            else:
                stage = "http_response"
                exchange(raw, host, token, mode, row)
    except (OSError, ValueError, IndexError) as exc:
        row.update(error=type(exc).__name__, error_stage=stage)
    return row


def exchange(conn, host, token, mode, row):
    nonce = base64.b64encode(secrets.token_bytes(16))
    websocket = mode == "wss"
    path = "/v1/ws" if websocket else "/probe"
    headers = [f"GET {path} HTTP/1.1", "Host: " + host, "Authorization: Bearer " + token]
    if websocket:
        headers += ["Connection: Upgrade", "Upgrade: websocket", "Sec-WebSocket-Version: 13",
                    "Sec-WebSocket-Key: " + nonce.decode()]
    else:
        headers.append("Connection: close")
    start = time.monotonic_ns()
    conn.sendall(("\r\n".join(headers) + "\r\n\r\n").encode())
    with conn.makefile("rb") as response:
        row["status"] = int(response.readline(1024).split()[1])
        parsed = {}
        for index in range(100):
            line = response.readline(4096)
            if line in {b"\r\n", b""}:
                break
            name, value = line.strip().split(b":", 1)
            parsed[name.lower()] = value.strip()
        else:
            raise ValueError("too many response headers")
        if websocket:
            row["verified"] = (row["status"] == 101 and
                               parsed.get(b"sec-websocket-accept") == challenge(nonce) and
                               response.read(len(FRAME)) == FRAME)
        else:
            row["verified"] = row["status"] == 200 and response.read(2) == b"ok"
    row["response_ns"] = time.monotonic_ns() - start


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    server = sub.add_parser("serve")
    client = sub.add_parser("sample")
    client.add_argument("--host", required=True)
    client.add_argument("--mode", choices=("private", "https", "wss"), required=True)
    client.add_argument("--count", type=int, default=3, choices=range(1, 31), metavar="1..30")
    client.add_argument("--family", choices=("first", "ipv4", "ipv6"), default="first")
    client.add_argument("--timeout", type=float, default=2.0)
    for parser in (server, client):
        parser.add_argument("--port", type=int, required=True)
        parser.add_argument("--token-file", type=Path, required=True)
    args = p.parse_args()
    token = args.token_file.read_text().strip()
    if not token or not token.isascii() or any(char.isspace() for char in token):
        p.error("expected single ASCII fixture credential")
    if args.cmd == "serve":
        serve(args.port, token)
        return 0
    if not 0 < args.timeout <= 5:
        p.error("timeout must be in (0, 5] seconds")
    families = {"first": socket.AF_UNSPEC, "ipv4": socket.AF_INET, "ipv6": socket.AF_INET6}
    verified = 0
    for index in range(args.count):
        row = sample(args.host, args.port, args.mode, token, args.timeout, index + 1, families[args.family])
        print(json.dumps(row, separators=(",", ":")), flush=True)
        verified += bool(row.get("verified"))
    return 0 if verified == args.count else 1


if __name__ == "__main__":
    sys.exit(main())
