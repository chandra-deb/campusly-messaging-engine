#!/usr/bin/env python3
"""Low-rate bounded TCP and certificate-validated HTTPS path probes.

The probe measures what actually happened on the role-local path: DNS lookup,
TCP connect, TLS handshake, HTTP time to first byte and HTTP completion.  A
transport timeout is never relabelled as packet loss.  Linux ``TCP_INFO``
retransmission counters are recorded separately, and an optional ICMP echo
probe reports loss independently when the host permits it.

Target hostnames/IPs stay out of the evidence.  Only a synthetic alias is
written, so a public run artifact cannot reveal provider addressing.
"""

from __future__ import annotations

import argparse
import errno
import math
import re
import shutil
import signal
import socket
import ssl
import struct
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import schema

HOSTNAME = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$")
ICMP_LOSS = re.compile(r"(\d+(?:\.\d+)?)%\s+packet loss")
ICMP_RTT = re.compile(r"rtt\s+min/avg/max/mdev\s*=\s*([\d.]+)/([\d.]+)/([\d.]+)")
ICMP_TIME = re.compile(r"time[=<]([\d.]+)\s*ms")
TCP_INFO_TOTAL_RETRANS_OFFSET = 100
TCP_INFO_RETRANS_OFFSET = 36
TCP_INFO_MIN_LENGTH = 104


@dataclass(frozen=True)
class Target:
    alias: str
    proto: str
    host: str
    port: int
    hostname: str
    path: str
    server_name: str

    def public(self) -> dict[str, Any]:
        # Host/IP, target path and server name are deliberately absent from the
        # public description: a path can contain a deployment-specific token.
        return {"alias": self.alias, "proto": self.proto, "tls": self.proto == "https"}


def parse_target(alias: str, raw: str) -> Target:
    schema.validate_alias(alias, "target alias")
    try:
        parsed = urlsplit(raw)
    except ValueError as exc:
        raise ValueError("target URL is invalid") from exc
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("target URLs must not contain credentials")
    if parsed.query or parsed.fragment:
        raise ValueError("target URLs must not contain a query or fragment")
    host = parsed.hostname
    if not host:
        raise ValueError("target URL needs a host")
    if parsed.scheme == "tcp":
        if parsed.path not in ("", "/"):
            raise ValueError("tcp target must be tcp://host:port")
        try:
            port = parsed.port
        except ValueError as exc:
            raise ValueError("target port is out of bounds") from exc
        if port is None:
            raise ValueError("tcp target must be tcp://host:port")
        if not 1 <= port <= 65535:
            raise ValueError("target port is out of bounds")
        return Target(alias, "tcp", host, port, host, "/", host)
    if parsed.scheme == "https":
        try:
            port = parsed.port or 443
        except ValueError as exc:
            raise ValueError("target port is out of bounds") from exc
        if not 1 <= port <= 65535:
            raise ValueError("target port is out of bounds")
        path = parsed.path or "/"
        if not path.startswith("/"):
            raise ValueError("target path is invalid")
        return Target(alias, "https", host, port, host, path, host)
    raise ValueError("only tcp:// and https:// targets are supported")


def tcp_info(sock: socket.socket) -> dict[str, int] | None:
    if not hasattr(socket, "TCP_INFO"):
        return None
    try:
        data = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 256)
    except OSError:
        return None
    if len(data) < TCP_INFO_MIN_LENGTH:
        return None
    retrans = struct.unpack_from("=I", data, TCP_INFO_RETRANS_OFFSET)[0]
    total = struct.unpack_from("=I", data, TCP_INFO_TOTAL_RETRANS_OFFSET)[0]
    if retrans > 1_000_000 or total > 1_000_000_000:
        return None
    return {"retransmits": retrans, "total_retransmits": total}


def _errno_name(exc: BaseException) -> str | None:
    return schema.errno_name(exc)


def _error_class(exc: BaseException, phase: str) -> str:
    if isinstance(exc, socket.timeout):
        return f"{phase}_timeout"
    if isinstance(exc, socket.gaierror):
        return "dns"
    number = getattr(exc, "errno", None)
    if number == errno.ECONNREFUSED:
        return f"{phase}_refused"
    if number in (errno.ENETUNREACH, errno.EHOSTUNREACH):
        return f"{phase}_unreachable"
    if number in (errno.ECONNRESET, errno.EPIPE):
        return f"{phase}_reset"
    return f"{phase}_error"


def _read_http_response(sock: socket.socket, target: Target, max_response_bytes: int) -> dict[str, Any]:
    host_header = f"[{target.hostname}]" if ":" in target.hostname else target.hostname
    if target.port != 443:
        host_header += f":{target.port}"
    request = (
        f"GET {target.path} HTTP/1.1\r\n"
        f"Host: {host_header}\r\n"
        "Connection: close\r\nUser-Agent: f3.2-telemetry/1\r\nAccept: */*\r\n\r\n"
    ).encode("ascii")
    started = time.monotonic_ns()
    sock.sendall(request)
    sent = time.monotonic_ns()
    buffer = b""
    header_end = -1
    first_byte: int | None = None
    while len(buffer) < 16_384:
        chunk = sock.recv(4096)
        if not chunk:
            break
        if first_byte is None:
            first_byte = time.monotonic_ns()
        buffer += chunk
        if b"\r\n\r\n" in buffer:
            header_end = buffer.index(b"\r\n\r\n") + 4
            break
    if header_end < 0:
        raise ValueError("incomplete HTTP headers")
    if first_byte is None:
        first_byte = time.monotonic_ns()
    header = buffer[:header_end].decode("iso-8859-1", "replace")
    first = header.split("\r\n", 1)[0].split()
    if len(first) < 2 or not first[0].startswith("HTTP/"):
        raise ValueError("invalid HTTP status line")
    status = int(first[1])
    body = buffer[header_end:][:max_response_bytes]
    while len(body) < max_response_bytes:
        chunk = sock.recv(min(65536, max_response_bytes - len(body)))
        if not chunk:
            break
        body += chunk
    finished = time.monotonic_ns()
    return {
        "http_status": status,
        "response_bytes": len(body),
        "http_send_ns": sent - started,
        "http_ttfb_ns": first_byte - sent,
        "http_total_ns": finished - started,
    }


def _ping(host: str, timeout: float) -> dict[str, Any]:
    binary = shutil.which("ping")
    if not binary:
        return {"status": "unavailable", "error": "ping_missing"}
    wait = max(1, int(math.ceil(timeout)))
    command = [binary, "-n", "-c", "1", "-W", str(wait), host]
    try:
        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=wait + 2,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return {"status": "unavailable", "error": "ping_exec"}
    text = completed.stdout + completed.stderr
    loss_match = ICMP_LOSS.search(text)
    if not loss_match:
        return {"status": "unavailable", "error": "ping_unparsed"}
    loss = float(loss_match.group(1))
    if loss >= 100:
        return {"status": "loss", "loss_percent": loss, "rtt_avg_ms": None}
    rtt = None
    rtt_match = ICMP_RTT.search(text)
    if rtt_match:
        rtt = float(rtt_match.group(2))
    else:
        time_match = ICMP_TIME.search(text)
        if time_match:
            rtt = float(time_match.group(1))
    return {"status": "ok", "loss_percent": loss, "rtt_avg_ms": rtt}


def _server_name_map(values: list[tuple[str, str]]) -> dict[str, str]:
    result: dict[str, str] = {}
    for alias, name in values:
        schema.validate_alias(alias, "server-name alias")
        if not HOSTNAME.fullmatch(name):
            raise ValueError("server name is invalid")
        result[alias] = name
    return result


def _parse_alias_value(value: str) -> tuple[str, str]:
    if "=" not in value:
        raise argparse.ArgumentTypeError("expected alias=value")
    alias, raw = value.split("=", 1)
    return alias.strip(), raw.strip()


def _http_status(value: str) -> int:
    try:
        status = int(value, 10)
    except ValueError:
        raise argparse.ArgumentTypeError("expected an HTTP status code") from None
    if not 100 <= status <= 599:
        raise argparse.ArgumentTypeError("HTTP status code must be in 100..599")
    return status


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--role", required=True)
    parser.add_argument("--clock-domain", required=True)
    parser.add_argument("--target", action="append", type=_parse_alias_value, required=True)
    parser.add_argument("--server-name", action="append", type=_parse_alias_value, default=[])
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--append", action="store_true")
    parser.add_argument("--run-id")
    parser.add_argument("--cell", choices=("C", "D"))
    parser.add_argument("--rep", type=int, default=0)
    parser.add_argument("--host-alias")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=2.0)
    parser.add_argument("--duration", type=float, default=0.0)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--max-response-bytes", type=int, default=65536)
    parser.add_argument("--ca-file", type=Path)
    parser.add_argument("--icmp-every", type=int, default=0)
    parser.add_argument("--icmp-timeout", type=float, default=1.0)
    parser.add_argument("--sync-uncertainty-ns", type=int, default=0)
    parser.add_argument("--allow-status", action="append", type=_http_status, default=[],
                        metavar="CODE", help="treat this HTTP status as a successful path probe")
    parser.add_argument("--fail-on-error", action="store_true")
    parser.add_argument("--quiet", action="store_true")
    return parser


def validate_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    if not schema.SAFE_SOURCE.fullmatch(args.role):
        parser.error("--role must be a short safe token")
    try:
        schema.validate_clock_domain(args.clock_domain)
        if args.run_id:
            schema.validate_alias(args.run_id, "run id")
        if args.host_alias:
            schema.validate_alias(args.host_alias, "host alias")
    except ValueError as exc:
        parser.error(str(exc))
    if args.rep < 0:
        parser.error("--rep must be non-negative")
    if not 1 <= args.count <= 10000:
        parser.error("--count must be in 1..10000")
    if not 0.2 <= args.interval <= 60:
        parser.error("--interval must be in [0.2, 60]")
    if not 0.1 <= args.timeout <= 30:
        parser.error("--timeout must be in [0.1, 30]")
    if args.duration < 0 or args.duration > 24 * 60 * 60:
        parser.error("--duration is out of bounds")
    if not 1024 <= args.max_response_bytes <= 8 * 1024 * 1024:
        parser.error("--max-response-bytes is out of bounds")
    if args.icmp_every < 0 or args.icmp_every > 100:
        parser.error("--icmp-every must be in 0..100")
    if not 0.2 <= args.icmp_timeout <= 10:
        parser.error("--icmp-timeout is out of bounds")
    if args.sync_uncertainty_ns < 0:
        parser.error("--sync-uncertainty-ns must be non-negative")
    if not args.target:
        parser.error("at least one --target is required")
    if len(args.target) > 8:
        parser.error("at most eight targets")
    aliases = [alias for alias, _ in args.target]
    if len(set(aliases)) != len(aliases):
        parser.error("duplicate target alias")
    if len(args.target) / args.interval > 10:
        parser.error("probe rate is above ten attempts per second")
    if args.server_name and not args.ca_file:
        # A custom SNI override is legitimate with system trust as well.
        pass


def _wait_until(deadline_ns: int, stop: threading.Event, stop_file: Path | None) -> bool:
    while True:
        if stop.is_set():
            return True
        if stop_file is not None and stop_file.exists():
            return True
        remaining = deadline_ns - time.monotonic_ns()
        if remaining <= 0:
            return False
        stop.wait(min(0.2, remaining / 1e9))


class Prober:
    def __init__(self, args: argparse.Namespace, writer: schema.JsonlWriter) -> None:
        self.args = args
        self.writer = writer
        self.targets = [parse_target(alias, raw) for alias, raw in args.target]
        names = _server_name_map(args.server_name)
        if set(names) - {target.alias for target in self.targets}:
            raise ValueError("server-name alias has no target")
        self.targets = [
            Target(
                target.alias,
                target.proto,
                target.host,
                target.port,
                target.hostname,
                target.path,
                names.get(target.alias, target.server_name),
            )
            for target in self.targets
        ]
        if args.ca_file is not None and not args.ca_file.is_file():
            raise ValueError("CA file is missing")
        # A declared non-success status proves reachability through a
        # path-filtering ingress (its own 404 is the healthy outcome) without
        # counting as an application or proxy request in measured metrics.
        self.allow_status = frozenset(args.allow_status)

    def _attempt(self, target: Target, attempt: int) -> dict[str, Any]:
        args = self.args
        bracket = schema.Bracket.open(args.clock_domain)
        durations: dict[str, int] = {}
        result: dict[str, Any] = {
            "schema": schema.SCHEMA,
            "type": "probe",
            "role": args.role,
            "clock_domain": args.clock_domain,
            "run_id": args.run_id,
            "cell": args.cell,
            "rep": args.rep,
            "host_alias": args.host_alias or args.role,
            "target_alias": target.alias,
            "proto": target.proto,
            "attempt": attempt,
            "ok": False,
            "error_class": None,
            "errno": None,
            "durations_ns": durations,
            "http_status": None,
            "response_bytes": 0,
            "tcp_retransmits": None,
            "tcp_total_retransmits": None,
            "tls_verified": False,
            "tls_version": None,
            "cert_expires_in_s": None,
            "icmp": {"status": "not_requested"},
        }
        sock: socket.socket | None = None
        total_start = time.monotonic_ns()
        phase = "dns"
        try:
            dns_start = time.monotonic_ns()
            try:
                addresses = socket.getaddrinfo(
                    target.host, target.port, type=socket.SOCK_STREAM
                )
            finally:
                durations["dns_ns"] = time.monotonic_ns() - dns_start
            if not addresses:
                raise OSError(errno.EHOSTUNREACH, "no address")
            family, socktype, proto, _, sockaddr = addresses[0]
            sock = socket.socket(family, socktype, proto)
            sock.settimeout(args.timeout)
            phase = "connect"
            connect_start = time.monotonic_ns()
            try:
                sock.connect(sockaddr)
            finally:
                durations["connect_ns"] = time.monotonic_ns() - connect_start
            if target.proto == "tcp":
                info = tcp_info(sock)
                if info:
                    result["tcp_retransmits"] = info["retransmits"]
                    result["tcp_total_retransmits"] = info["total_retransmits"]
                result["ok"] = True
            else:
                phase = "tls"
                context = ssl.create_default_context(cafile=str(args.ca_file) if args.ca_file else None)
                tls_start = time.monotonic_ns()
                try:
                    sock = context.wrap_socket(sock, server_hostname=target.server_name)
                finally:
                    durations["tls_ns"] = time.monotonic_ns() - tls_start
                result["tls_verified"] = True
                result["tls_version"] = sock.version()
                certificate = sock.getpeercert()
                if certificate and certificate.get("notAfter"):
                    try:
                        expires = ssl.cert_time_to_seconds(certificate["notAfter"])
                        result["cert_expires_in_s"] = int(expires - time.time())
                    except (ValueError, TypeError):
                        pass
                phase = "http"
                http = _read_http_response(sock, target, args.max_response_bytes)
                durations.update(
                    {
                        "http_send_ns": http["http_send_ns"],
                        "http_ttfb_ns": http["http_ttfb_ns"],
                        "http_total_ns": http["http_total_ns"],
                    }
                )
                result["http_status"] = http["http_status"]
                result["response_bytes"] = http["response_bytes"]
                info = tcp_info(sock)
                if info:
                    result["tcp_retransmits"] = info["retransmits"]
                    result["tcp_total_retransmits"] = info["total_retransmits"]
                if 200 <= http["http_status"] < 400 or http["http_status"] in self.allow_status:
                    result["ok"] = True
                else:
                    result["error_class"] = "http_status"
        except ssl.SSLCertVerificationError as exc:
            result["error_class"] = "tls_verify"
            result["errno"] = _errno_name(exc)
        except ssl.SSLError as exc:
            result["error_class"] = "tls_handshake"
            result["errno"] = _errno_name(exc)
        except socket.gaierror as exc:
            result["error_class"] = "dns"
            result["errno"] = _errno_name(exc)
        except (socket.timeout, OSError) as exc:
            result["error_class"] = _error_class(exc, phase)
            result["errno"] = _errno_name(exc)
        except ValueError:
            result["error_class"] = "http_protocol"
        except Exception:  # noqa: BLE001 - probe failures are always evidence
            result["error_class"] = "internal"
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        if args.icmp_every and attempt % args.icmp_every == 0:
            durations["total_ns"] = time.monotonic_ns() - total_start
            result["icmp"] = _ping(target.host, args.icmp_timeout)
        else:
            durations["total_ns"] = time.monotonic_ns() - total_start
        bracket.close()
        result.update(bracket.fields())
        return result

    def run(self) -> int:
        args = self.args
        stop = threading.Event()

        def handle_signal(_signum: int, _frame: Any) -> None:
            stop.set()

        previous_term = signal.signal(signal.SIGTERM, handle_signal)
        previous_int = signal.signal(signal.SIGINT, handle_signal)
        start_bracket = schema.Bracket.open(args.clock_domain)
        start = {
            "schema": schema.SCHEMA,
            "type": "probe_start",
            "role": args.role,
            "clock_domain": args.clock_domain,
            "run_id": args.run_id,
            "cell": args.cell,
            "rep": args.rep,
            "host_alias": args.host_alias or args.role,
            "seq": 0,
            "config": {
                "targets": [target.public() for target in self.targets],
                "count_per_target": args.count,
                "interval_ns": int(args.interval * 1e9),
                "timeout_ns": int(args.timeout * 1e9),
                "max_response_bytes": args.max_response_bytes,
                "ca_configured": args.ca_file is not None,
                "icmp_every": args.icmp_every,
                "allow_status": sorted(self.allow_status),
                "sync_uncertainty_ns": args.sync_uncertainty_ns,
                "tls_verification": "required",
            },
        }
        start_bracket.close()
        start.update(start_bracket.fields())
        self.writer.write(start)

        attempts = 0
        failures = 0
        per_target = {target.alias: {"attempts": 0, "failures": 0} for target in self.targets}
        run_start = time.monotonic_ns()
        interval_ns = int(args.interval * 1e9)
        duration_ns = int(args.duration * 1e9)
        stop_reason = "complete"
        cycle = 0
        try:
            while cycle < args.count:
                if stop.is_set():
                    stop_reason = "stop_signal"
                    break
                if args.stop_file is not None and args.stop_file.exists():
                    stop_reason = "stop_file"
                    break
                if duration_ns and time.monotonic_ns() - run_start >= duration_ns:
                    stop_reason = "duration"
                    break
                expected = run_start + cycle * interval_ns
                if time.monotonic_ns() < expected:
                    if _wait_until(expected, stop, args.stop_file):
                        stop_reason = "stop_signal" if stop.is_set() else "stop_file"
                        break
                for target in self.targets:
                    result = self._attempt(target, cycle)
                    self.writer.write(result)
                    attempts += 1
                    per_target[target.alias]["attempts"] += 1
                    if not result["ok"]:
                        failures += 1
                        per_target[target.alias]["failures"] += 1
                cycle += 1
        finally:
            stop_bracket = schema.Bracket.open(args.clock_domain)
            stop_record = {
                "schema": schema.SCHEMA,
                "type": "probe_stop",
                "role": args.role,
                "clock_domain": args.clock_domain,
                "run_id": args.run_id,
                "cell": args.cell,
                "rep": args.rep,
                "host_alias": args.host_alias or args.role,
                "seq": attempts,
                "attempts": attempts,
                "failures": failures,
                "per_target": per_target,
                "stop_reason": stop_reason,
                "duration_ns": time.monotonic_ns() - run_start,
                "records_written": self.writer.records + 1,
            }
            stop_bracket.close()
            stop_record.update(stop_bracket.fields())
            self.writer.write(stop_record)
            self.writer.close()
            signal.signal(signal.SIGTERM, previous_term)
            signal.signal(signal.SIGINT, previous_int)
        if not args.quiet:
            print(
                f"probe: role={args.role} targets={len(self.targets)} "
                f"attempts={attempts} failures={failures} stop={stop_reason} out={args.out}"
            )
        if attempts == 0:
            return 1
        if args.fail_on_error and failures:
            return 1
        return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    validate_args(parser, args)
    for alias, raw in args.target:
        try:
            parse_target(alias, raw)
        except ValueError:
            print("probe: invalid target configuration", file=sys.stderr)
            return 2
    try:
        _server_name_map(args.server_name)
    except ValueError:
        print("probe: invalid server-name configuration", file=sys.stderr)
        return 2
    try:
        writer = schema.JsonlWriter(args.out, append=args.append)
    except (OSError, ValueError) as exc:
        print(f"probe: cannot open output ({type(exc).__name__})", file=sys.stderr)
        return 2
    try:
        prober = Prober(args, writer)
    except ValueError:
        writer.close()
        print("probe: invalid target configuration", file=sys.stderr)
        return 2
    return prober.run()


if __name__ == "__main__":
    sys.exit(main())
