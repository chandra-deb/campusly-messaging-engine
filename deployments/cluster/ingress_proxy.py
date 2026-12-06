#!/usr/bin/env python3
"""Origin ingress proxy for the split-role F3.2 laboratory.

The managed ingress terminates TLS and forwards plain HTTP to this
process. This proxy only decides a destination: WebSocket upgrades go to
the edge guest over the permitted private path, everything else goes to
the API on the same host. It forwards bytes unchanged, so the API and
edge see the original request line, headers and body.

Configuration:
    PROXY_LISTEN   listen address, default 0.0.0.0:18080
    HTTP_TARGET    host:port for ordinary requests, for example api:8090
    WS_TARGET      host:port for upgrades, for example 10.66.32.11:8092
"""

from __future__ import annotations

import os
import socket
import socketserver
import sys
import threading

MAX_HEADER_BYTES = 32 * 1024
IDLE_SECONDS = 300


def split_address(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    if not host or not port.isdigit():
        raise ValueError(f"expected host:port, got {value!r}")
    return host, int(port)


def is_upgrade(head: bytes) -> bool:
    """Route only a real WebSocket handshake to the edge.

    Every WebSocket handshake carries ``Upgrade: websocket``. Checking
    ``Connection: upgrade`` alone would misroute an ordinary keep-alive
    request to the edge, which rejects anything that is not a handshake.
    """
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"upgrade" and b"websocket" in value.strip().lower():
            return True
    return False


class Proxy(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        client = self.request
        client.settimeout(30)
        head = b""
        try:
            while b"\r\n\r\n" not in head:
                chunk = client.recv(4096)
                if not chunk:
                    return
                head += chunk
                if len(head) > MAX_HEADER_BYTES:
                    return
        except OSError:
            return
        address = self.server.ws_target if is_upgrade(head) else self.server.http_target
        try:
            upstream = socket.create_connection(address, timeout=10)
        except OSError:
            # The ingress has already committed to a response, so the only
            # honest signal left is to close the connection.
            return
        with upstream:
            client.settimeout(None)
            upstream.settimeout(None)
            try:
                upstream.sendall(head)
            except OSError:
                return
            self.relay(client, upstream)

    @staticmethod
    def relay(client: socket.socket, upstream: socket.socket) -> None:
        def forward(source: socket.socket, destination: socket.socket) -> None:
            source.settimeout(IDLE_SECONDS)
            try:
                while True:
                    chunk = source.recv(64 * 1024)
                    if not chunk:
                        break
                    destination.sendall(chunk)
            except OSError:
                pass
            finally:
                try:
                    destination.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

        threads = [
            threading.Thread(target=forward, args=(client, upstream), daemon=True),
            threading.Thread(target=forward, args=(upstream, client), daemon=True),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def main() -> int:
    try:
        listen = split_address(os.environ.get("PROXY_LISTEN", "0.0.0.0:18080"))
        http_target = split_address(os.environ["HTTP_TARGET"])
        ws_target = split_address(os.environ["WS_TARGET"])
    except (KeyError, ValueError) as exc:
        print(f"ingress proxy configuration failed: {exc}", file=sys.stderr)
        return 2
    server = Server(listen, Proxy)
    server.http_target = http_target
    server.ws_target = ws_target
    print(f"listening on {listen[0]}:{listen[1]} http={http_target[0]}:{http_target[1]} "
          f"ws={ws_target[0]}:{ws_target[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
