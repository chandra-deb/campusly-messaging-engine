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
import json
import stat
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
    # Seed stale role-wide telemetry credentials so the renderer's removal
    # assertion cannot pass vacuously on a first run.
    work.mkdir(parents=True, exist_ok=True)
    for role in ("api", "edge"):
        (work / f"telemetry-{role}.env").write_text("F3_STALE=1\n", encoding="utf-8")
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

    check("only database and broker receive a telemetry env", set(telemetry_envs) == {"postgres", "redis"})
    values = cluster.parse_env(work / "cluster.env")
    pg_password = values["TELEMETRY_PG_PASSWORD"]
    check("database receives telemetry password", envs["postgres"].get("TELEMETRY_PG_PASSWORD") == pg_password)
    check("other roles receive no telemetry database secret", all(
        pg_password not in path.read_text() for r, uploads in files.items() if r != "postgres"
        for k, path in uploads.items() if k in {"env", "telemetry_env"}))
    check("API and edge receive no broker monitor secret", all(
        values["REDIS_MONITOR_PASSWORD"] not in files[r]["env"].read_text() for r in ("api", "edge")))
    check("stale API and edge telemetry credentials removed", all(
        not (work / f"telemetry-{r}.env").exists() for r in ("api", "edge")))
    # Rendered credentials stay owner-only even under the repository's
    # default POSIX ACL.
    rendered = [paths["env"] for paths in files.values()]
    rendered += [paths["telemetry_env"] for paths in files.values() if "telemetry_env" in paths]
    rendered.append(work / "cluster.env")
    check("rendered credential files are mode 0600", all(
        stat.S_IMODE(path.stat().st_mode) == 0o600 for path in rendered),
        str([(str(p), oct(stat.S_IMODE(p.stat().st_mode))) for p in rendered
             if stat.S_IMODE(p.stat().st_mode) != 0o600]))
    check("database collector uses dedicated loopback role",
          telemetry_envs.get("postgres") == {"F3_PG_DSN":
              f"postgresql://f32_telemetry:{pg_password}@127.0.0.1:5432/messaging?sslmode=disable&connect_timeout=5"})
    check("broker collector uses dedicated loopback role", telemetry_envs.get("redis") == {
        "F3_REDIS_URL": f"redis://monitor:{values['REDIS_MONITOR_PASSWORD']}@127.0.0.1:6379/0"})
    check("database uploads telemetry initialization", files["postgres"].get("init_telemetry") ==
          ROOT / "deployments/cluster/init-telemetry.sh" and files["postgres"]["init_telemetry"].is_file())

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
        services = {}
        for role, paths in files.items():
            proc = subprocess.run(
                ["docker", "compose", "--env-file", str(paths["env"]),
                 "-p", f"f32-static-{role}", "-f", str(paths["compose"]), "config", "--format", "json"],
                capture_output=True, text=True)
            check(f"{role} compose resolves", proc.returncode == 0)
            if proc.returncode == 0:
                services.update(json.loads(proc.stdout)["services"])
        for name in ("api", "worker", "migrate", "ingress", "edge", "redis"):
            service = services.get(name, {})
            check(f"{name} read-only", service.get("read_only") is True)
            check(f"{name} drops every capability", service.get("cap_drop") == ["ALL"])
            check(f"{name} forbids privilege escalation", "no-new-privileges:true" in service.get("security_opt", []))
        for name, target, expected in (
            ("db", 5432, {"127.0.0.1", "10.66.32.12"}),
            ("redis", 6379, {"127.0.0.1", "10.66.32.13"}),
            ("api", 8090, {"127.0.0.1"}), ("worker", 8091, {"127.0.0.1"}),
            ("edge", 8093, {"127.0.0.1"}), ("ingress", 8094, {"127.0.0.1"}),
        ):
            ports = services.get(name, {}).get("ports", [])
            matches = [p for p in ports if p["target"] == target or str(p["published"]) == str(target)]
            check(f"{name} port {target} has exact bindings", len(matches) == len(expected)
                  and {p.get("host_ip") for p in matches} == expected
                  and all(str(p["published"]) == str(target) and p["target"] == target for p in matches))
        redis = services.get("redis", {})
        check("broker CPU capped at one vCPU", float(redis.get("cpus", 0)) == 1.0)
        check("broker memory capped at two GiB", int(redis.get("mem_limit", 0)) == 2147483648)
        check("broker swap capped at two GiB", int(redis.get("memswap_limit", 0)) == 2147483648)
        command = " ".join(redis.get("command", []))
        monitor = [line.split() for line in command.splitlines()
                   if line.strip().startswith("user monitor ")]
        check("monitor ACL clears channel grants", any("resetchannels" in tokens for tokens in monitor))
        check("monitor ACL permits only PUBSUB NUMSUB", any("+pubsub|numsub" in tokens
              for tokens in monitor) and all("+pubsub" not in tokens for tokens in monitor))
        db = services.get("db", {})
        check("database preloads statement statistics", "shared_preload_libraries=pg_stat_statements" in db.get("command", []))
        check("database enables query IDs", "compute_query_id=on" in db.get("command", []))
        check("database mounts telemetry init read-only", any(
            v.get("target") == "/docker-entrypoint-initdb.d/02-telemetry.sh"
            and Path(v["source"]).resolve() == files["postgres"]["init_telemetry"]
            and v.get("read_only") is True for v in db.get("volumes", [])))
        check("ingress disables request logging",
              services.get("ingress", {}).get("environment", {}).get("PROXY_LOG_REQUESTS") == "false")

    failed = 0
    for name, ok, detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}{'' if ok else ': ' + detail}")
        failed += 0 if ok else 1
    print(f"\n{len(results) - failed}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
