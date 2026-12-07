#!/usr/bin/env python3
"""Static checks for the split-role deployment.

These run without a cluster and without provider credentials. They render
each role's environment from a synthetic topology, resolve every Compose
file, and assert the least-privilege and topology invariants that the
live windows proved are easy to break.

    python3 -B deployments/cluster/verify_static.py [--skip-docker]
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/f3.2"))
import cluster  # noqa: E402

STATE = {
    "prefix": "f32-static",
    "guest_specs": {
        "api": {"private_ipv4": "10.66.32.10"},
        "edge": {"private_ipv4": "10.66.32.11"},
        "postgres": {"private_ipv4": "10.66.32.12"},
        "redis": {"private_ipv4": "10.66.32.13"},
        "generator": {"private_ipv4": "10.66.32.14"},
    },
}

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, bool(ok), detail))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-docker", action="store_true")
    args = parser.parse_args()

    work = ROOT / ".local/f3.2/static-check"
    files = cluster.role_files(work, STATE, "f32-engine:check", "f32-ingress:check")
    envs = {role: cluster.parse_env(paths["env"]) for role, paths in files.items()}

    # Least privilege: a role must not receive a credential it has no use
    # for, because a compromised guest would then speak as its peer.
    check("edge holds no worker publish credential", "REDIS_PASSWORD" not in envs["edge"])
    check("edge holds no test or monitor credential",
          not {"REDIS_TEST_PASSWORD", "REDIS_MONITOR_PASSWORD"} & envs["edge"].keys())
    check("edge holds no database owner credential", "DB_ADMIN_PASSWORD" not in envs["edge"])
    check("api holds no edge subscribe credential", "REDIS_EDGE_PASSWORD" not in envs["api"])
    check("api holds no database owner credential", "DB_ADMIN_PASSWORD" not in envs["api"])
    check("postgres holds no broker credential",
          not any(key.startswith("REDIS_") for key in envs["postgres"]))
    check("redis holds no database credential",
          not any(key.startswith("DB_") for key in envs["redis"]))
    check("both engine hosts receive the engine image", all(
        envs[role].get("ENGINE_IMAGE") == "f32-engine:check" for role in ("api", "edge")))

    # Telemetry credentials are read-only and never carry the worker or
    # database-owner secrets.
    telemetry_envs = {role: cluster.parse_env(paths["telemetry_env"])
                      for role, paths in files.items() if "telemetry_env" in paths}
    check("telemetry env carries only service URLs", all(
        set(env) <= {"F3_PG_DSN", "F3_REDIS_URL"} for env in telemetry_envs.values()))
    check("telemetry broker URL uses the read-only monitor user", all(
        "//monitor:" in env.get("F3_REDIS_URL", "") for env in telemetry_envs.values()
        if "F3_REDIS_URL" in env))
    check("generator carries no telemetry credential", "generator" not in telemetry_envs)

    # Topology: the managed route, not the VPC, admits the proxy listener,
    # while data ports stay bound to the private address.
    check("proxy listens on all interfaces", envs["api"].get("PROXY_BIND") == "0.0.0.0")
    check("database binds the private address",
          envs["postgres"].get("DB_BIND") == "10.66.32.12")
    check("broker binds the private address", envs["redis"].get("REDIS_BIND") == "10.66.32.13")
    check("edge binds the private address", envs["edge"].get("EDGE_BIND") == "10.66.32.11")
    check("edge upstream is the private edge", envs["api"].get("EDGE_WS_URL") == "http://10.66.32.11:8092")
    check("ingress image is pinned", envs["api"].get("INGRESS_IMAGE") == "f32-ingress:check")

    # The proxy only accepts private or loopback IP-literal upstreams.
    upstream = envs["api"].get("EDGE_WS_URL", "")
    check("edge upstream is an IP literal", upstream.startswith("http://10."))

    if not args.skip_docker:
        for role in ("postgres", "redis", "api", "edge"):
            proc = subprocess.run(
                ["docker", "compose", "--env-file", str(files[role]["env"]),
                 "-p", f"f32-static-{role}", "-f", str(files[role]["compose"]), "config", "-q"],
                capture_output=True, text=True)
            check(f"{role} compose resolves", proc.returncode == 0,
                  proc.stderr.strip()[-200:])

    failed = 0
    for name, ok, detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}{'' if ok else ': ' + detail}")
        failed += 0 if ok else 1
    print(f"\n{len(results) - failed}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
