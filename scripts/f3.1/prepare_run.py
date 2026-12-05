#!/usr/bin/env python3
"""Prepare one F3.1 run: provision a fresh room, mint tokens, write the
private harness config and the public frozen manifest.

This script performs setup only. It does not send measured traffic. The private
config contains bearer tokens and must stay under .local/ (gitignored).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk/python"))
from messaging import Client, MessagingError  # noqa: E402

SAFE_RUN = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
SAFE_SUBJECT = re.compile(r"^[A-Za-z0-9._-]{1,128}$")


def token(
    devissuer: Path, issuer_dir: Path, kind: str, subject: str, scopes: str, ttl: str
) -> str:
    return subprocess.check_output(
        [str(devissuer), "token", "-ttl", ttl, str(issuer_dir), kind, subject, scopes],
        text=True,
        timeout=15,
    ).strip()


def wait_ready(url: str, timeout: float = 25.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urlopen(url, timeout=2) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        time.sleep(0.25)
    raise SystemExit(f"not ready: {url}")


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def resolve(path: str) -> Path:
    candidate = Path(path)
    return candidate if candidate.is_absolute() else ROOT / candidate


def compose_image_ids(project: str) -> dict[str, str]:
    if not project:
        return {}
    try:
        listing = subprocess.check_output(
            [
                "docker",
                "ps",
                "--filter",
                f"label=com.docker.compose.project={project}",
                "--format",
                '{{.Names}}|{{.Label "com.docker.compose.service"}}',
            ],
            text=True,
            timeout=10,
        )
        names = {}
        for line in listing.splitlines():
            if "|" in line:
                name, service = line.split("|", 1)
                names[service] = name
        images = {}
        for service in ("db", "redis", "api", "worker", "edge"):
            name = names.get(service)
            if not name:
                continue
            images[service] = subprocess.check_output(
                ["docker", "inspect", "--format", "{{.Image}}", name],
                text=True,
                timeout=10,
            ).strip()
        return images
    except (OSError, subprocess.SubprocessError):
        return {}


def parse_csv(text: str, cast):
    return [cast(item.strip()) for item in text.split(",") if item.strip()]


def parse_cpuset(text: str, label: str) -> str:
    values = []
    for item in text.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            value = int(item)
        except ValueError as error:
            raise SystemExit(f"{label} cpuset must be comma-separated integers") from error
        if value < 0:
            raise SystemExit(f"{label} cpuset must be non-negative")
        values.append(value)
    if not values:
        raise SystemExit(f"{label} cpuset must not be empty")
    return ",".join(str(value) for value in values)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--api-base", required=True)
    parser.add_argument("--edge-ws-url", required=True)
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--private-dir", required=True)
    parser.add_argument("--readers", type=int, default=20)
    parser.add_argument("--parity-readers", type=int, default=5)
    parser.add_argument("--rate", type=float, default=20.0)
    parser.add_argument("--warmup", type=int, default=30)
    parser.add_argument("--measure", type=int, default=120)
    parser.add_argument("--drain", type=int, default=10)
    parser.add_argument("--seed", type=int, default=101)
    parser.add_argument("--rep", type=int, default=0)
    parser.add_argument("--arrival", default="poisson")
    parser.add_argument("--payload-sizes", default="256,1024")
    parser.add_argument("--payload-mix", default="0.5,0.5")
    parser.add_argument("--devissuer", default=".local/devissuer")
    parser.add_argument("--issuer-dir", default=".local/issuer")
    parser.add_argument("--host-report", default=".local/host-qualify-codespace.json")
    parser.add_argument("--compose-project", default="")
    parser.add_argument("--ttl", default="9m")
    parser.add_argument("--max-in-flight", type=int, default=8)
    parser.add_argument("--db-cpuset", default="0")
    parser.add_argument("--api-cpuset", default="1")
    parser.add_argument("--edge-cpuset", default="1")
    parser.add_argument("--worker-cpuset", default="2")
    parser.add_argument("--redis-cpuset", default="2")
    parser.add_argument("--generator-cpuset", default="2")
    parser.add_argument("--reader-cpuset", default="3")
    args = parser.parse_args()

    if not SAFE_RUN.match(args.run_id):
        raise SystemExit("run id must match ^[A-Za-z0-9._-]{1,80}$")
    if args.readers < 1 or args.readers > 60:
        raise SystemExit("readers must be in 1..60 (the provisioner allows 64 members including the sender)")
    if args.parity_readers < 0 or args.parity_readers > 20:
        raise SystemExit("parity readers must be in 0..20")
    if 1 + args.readers + args.parity_readers > 64:
        raise SystemExit("sender plus primary and parity readers must be at most 64 members")
    if args.rate <= 0:
        raise SystemExit("rate must be positive")
    if args.measure <= 0:
        raise SystemExit("measure seconds must be positive")
    if args.max_in_flight < 1 or args.max_in_flight > 1024:
        raise SystemExit("max in flight must be in 1..1024")
    cpuset = {
        "db": parse_cpuset(args.db_cpuset, "db"),
        "api": parse_cpuset(args.api_cpuset, "api"),
        "edge": parse_cpuset(args.edge_cpuset, "edge"),
        "worker": parse_cpuset(args.worker_cpuset, "worker"),
        "redis": parse_cpuset(args.redis_cpuset, "redis"),
        "generator": parse_cpuset(args.generator_cpuset, "generator"),
        "readers": parse_cpuset(args.reader_cpuset, "readers"),
    }

    payload_sizes = parse_csv(args.payload_sizes, int)
    payload_mix = parse_csv(args.payload_mix, float)
    if not payload_sizes or len(payload_sizes) != len(payload_mix):
        raise SystemExit("payload sizes and mix must be non-empty and equal length")
    if abs(sum(payload_mix) - 1.0) > 1e-6:
        raise SystemExit("payload mix must sum to 1.0")
    for size in payload_sizes:
        if size < 1 or size > 8192:
            raise SystemExit("payload sizes must be in 1..8192")

    run_dir = resolve(args.run_dir)
    private_dir = resolve(args.private_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    private_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "raw").mkdir(exist_ok=True)
    (run_dir / "run").mkdir(exist_ok=True)
    (run_dir / "logs").mkdir(exist_ok=True)
    (run_dir / "host").mkdir(exist_ok=True)

    host_summary = {}
    host_report_path = resolve(args.host_report)
    if host_report_path.is_file():
        report = json.loads(host_report_path.read_text(encoding="utf-8"))
        if report.get("status") != "PASS":
            raise SystemExit(f"host qualification is not PASS: {host_report_path}")
        (run_dir / "host" / "host-qualify.json").write_bytes(host_report_path.read_bytes())
        host_summary = {
            "status": report.get("status"),
            "hostname": report.get("hostname"),
            "platform": report.get("platform"),
            "cpus": report.get("cpu", {}).get("logical_cpus"),
            "memory_total_bytes": report.get("memory", {}).get("MemTotal"),
            "docker_server": report.get("docker", {}).get("server_version"),
            "docker_compose": report.get("docker", {}).get("compose"),
            "idle_baseline": report.get("idle_baseline"),
            "fsync": report.get("fsync"),
            "report_sha256": digest(host_report_path),
        }
    else:
        raise SystemExit(f"host qualification report not found: {host_report_path}")

    wait_ready(args.api_base.rstrip("/") + "/readyz")

    sender_subject = "sender"
    reader_subjects = [f"r{index:02d}" for index in range(1, args.readers + 1)]
    parity_subjects = [f"py{index:02d}" for index in range(1, args.parity_readers + 1)]
    for subject in [sender_subject, *reader_subjects, *parity_subjects]:
        if not SAFE_SUBJECT.match(subject):
            raise SystemExit(f"invalid subject: {subject}")

    devissuer = resolve(args.devissuer)
    issuer_dir = resolve(args.issuer_dir)
    if not devissuer.is_file() or not issuer_dir.is_dir():
        raise SystemExit("missing .local/devissuer or .local/issuer; run make prepare")
    service_token = token(devissuer, issuer_dir, "service", "adapter", "provision", args.ttl)
    sender_token = token(devissuer, issuer_dir, "human", sender_subject, "send", args.ttl)
    reader_tokens = [
        token(devissuer, issuer_dir, "human", subject, "history", args.ttl)
        for subject in reader_subjects
    ]
    parity_tokens = [
        token(devissuer, issuer_dir, "human", subject, "history", args.ttl)
        for subject in parity_subjects
    ]

    try:
        service = Client(args.api_base, lambda: service_token)
        members = [{"kind": "human", "sub": sender_subject}] + [
            {"kind": "human", "sub": subject}
            for subject in [*reader_subjects, *parity_subjects]
        ]
        room_id = service.provision(
            "group", members, visibility="private", admission="managed"
        )
    except MessagingError as error:
        raise SystemExit(f"provision failed: HTTP {error.status} {error.code}") from error
    if not room_id:
        raise SystemExit("provision returned an empty room id")

    workload = {
        "arrival": args.arrival,
        "offered_rate_per_second": args.rate,
        "warmup_seconds": args.warmup,
        "measure_seconds": args.measure,
        "drain_seconds": args.drain,
        "payload_sizes": payload_sizes,
        "payload_mix": payload_mix,
        "max_in_flight": args.max_in_flight,
        "history_page_limit": 100,
        "fetch_retry_millis": 5,
        "fetch_timeout_millis": 2000,
    }
    private = {
        "schema_version": 1,
        "run_id": args.run_id,
        "rep": args.rep,
        "seed": args.seed,
        "api_base": args.api_base.rstrip("/"),
        "edge_ws_url": args.edge_ws_url,
        "room_id": room_id,
        "sender": {"id": f"human:{sender_subject}", "token": sender_token},
        "readers": [
            {"id": f"human:{subject}", "token": reader_token}
            for subject, reader_token in zip(reader_subjects, reader_tokens)
        ],
        "parity_readers": [
            {"id": f"human:{subject}", "token": parity_token}
            for subject, parity_token in zip(parity_subjects, parity_tokens)
        ],
        "workload": workload,
    }
    private_path = private_dir / "run.json"
    private_path.write_text(json.dumps(private, indent=2) + "\n", encoding="utf-8")
    os.chmod(private_path, 0o600)

    try:
        git_sha = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True, timeout=10
        ).strip()
    except (OSError, subprocess.SubprocessError):
        git_sha = "unknown"

    compose_path = ROOT / "compose.yaml"
    try:
        run_rel = run_dir.relative_to(ROOT)
    except ValueError:
        run_rel = run_dir
    manifest = {
        "schema_version": 1,
        "run_id": args.run_id,
        "rep": args.rep,
        "seed": args.seed,
        "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_sha": git_sha,
        "compose_sha256": digest(compose_path) if compose_path.is_file() else None,
        "host": host_summary,
        "image_ids": compose_image_ids(args.compose_project),
        "rooms": [
            {
                "id": room_id,
                "kind": "group",
                "sender": f"human:{sender_subject}",
                "readers": [f"human:{subject}" for subject in reader_subjects],
                "parity_readers": [f"human:{subject}" for subject in parity_subjects],
            }
        ],
        "workload": workload,
        "seeds": [args.seed],
        "analysis": {
            "p99_min_completions": 10000,
            "bootstrap_resamples": 2000,
            "bootstrap_seed": 12345,
            "percentile_method": "nearest-rank",
            "per_message_p99": "exploratory",
        },
        "resources": {
            "cpus": 4,
            "memory_gib": 16,
            "cpuset": cpuset,
            "unrelated_services": "stopped",
            "host_qualification": "host/host-qualify.json",
        },
        "exclusions": [
            "no F4 subscription aggregation",
            "no F5 replica, issuer or broker fault matrix",
            "no F7 Core integration or F8 durable consumer",
            "no TLS, mobile client or load balancer",
            "no wire or schema changes",
            "no many-room or direct-room fanout",
            "no Redis durability or PostgreSQL failover",
        ],
        "commands": {
            "analyze": (
                "python3 docs/experiments/f3.1/analysis/analyze.py "
                f"--run-dir {run_rel} --out {run_rel}/analysis"
            )
        },
    }
    (run_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    print(f"run: {args.run_id}")
    print(f"room: {room_id}")
    print(f"readers: {args.readers} primary, {args.parity_readers} Python parity")
    print(f"rate: {args.rate}/s; warmup {args.warmup}s; measure {args.measure}s; drain {args.drain}s")
    print(
        f"cpuset: db={cpuset['db']} api={cpuset['api']} edge={cpuset['edge']} "
        f"worker={cpuset['worker']} redis={cpuset['redis']} "
        f"generator={cpuset['generator']} readers={cpuset['readers']}; "
        f"max_in_flight={args.max_in_flight}"
    )
    print(f"run dir: {run_dir}")
    print(f"private config: {private_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
