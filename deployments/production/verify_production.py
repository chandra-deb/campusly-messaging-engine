#!/usr/bin/env python3
"""Static checks for the production deployment template and root Compose pool passthroughs.

Pure Python 3 standard library: no PyYAML and no third-party packages.

    python3 -B deployments/production/verify_production.py
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROD_DIR = ROOT / "deployments/production"
ROOT_COMPOSE_PATH = ROOT / "compose.yaml"
PROD_COMPOSE_PATH = PROD_DIR / "compose.yaml"
ENV_EXAMPLE_PATH = PROD_DIR / "production.env.example"
README_PATH = PROD_DIR / "README.md"
MAIN_GO_PATH = ROOT / "cmd/messaging/main.go"
DOCKER = shutil.which("docker")

REQUIRED_VARS = (
    "MESSAGING_IMAGE",
    "APP_ID",
    "TOKEN_ISSUER",
    "CORS_ALLOWED_ORIGINS",
    "WS_ALLOWED_ORIGINS",
    "DB_ADMIN_PASSWORD",
    "MESSAGING_PASSWORD",
    "REDIS_PASSWORD",
    "REDIS_EDGE_PASSWORD",
    "REDIS_MONITOR_PASSWORD",
    "PUBLIC_KEYS_FILE",
)
ROLE_POOL_DEFAULTS = {
    "api": ("API", "16", "16", "30m", "15m"),
    "worker": ("WORKER", "4", "4", "30m", "15m"),
    "edge": ("EDGE", "12", "12", "30m", "15m"),
}
FORBIDDEN_STRINGS = ("campusly", "nuist", "cams")
GO_DURATION_RE = re.compile(r"^(?:\d+(?:\.\d+)?(?:ns|us|µs|μs|ms|s|m|h))+$")
HOST_RE = re.compile(r"^[a-z0-9_-]+(?:\.[a-z0-9_-]+)*\.?$")

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, bool(ok), detail))


def has_forbidden(text: str) -> list[str]:
    lowered = text.lower()
    return [word for word in FORBIDDEN_STRINGS if word in lowered]


def parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ValueError(f"malformed env line in {path.name}: {raw!r}")
        key, value = line.split("=", 1)
        key = key.strip()
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ValueError(f"invalid env key in {path.name}: {key!r}")
        values[key] = value.strip()
    return values


def parse_positive_go_duration(raw: str) -> bool:
    if not raw or raw != raw.strip():
        return False
    body = raw[1:] if raw.startswith("+") else raw
    if not body or not GO_DURATION_RE.fullmatch(body):
        return False
    units = {
        "ns": 1e-9,
        "us": 1e-6,
        "µs": 1e-6,
        "μs": 1e-6,
        "ms": 1e-3,
        "s": 1.0,
        "m": 60.0,
        "h": 3600.0,
    }
    total = 0.0
    for value, unit in re.findall(r"(\d+(?:\.\d+)?)(ns|us|µs|μs|ms|s|m|h)", body):
        total += float(value) * units[unit]
    # A zero-valued duration is syntactically valid in Go but not positive.
    return total > 0.0


def is_canonical_https_origin(raw: str) -> bool:
    if not raw.startswith("https://"):
        return False
    authority = raw[len("https://"):]
    if not authority or any(ch in authority for ch in "/?#@*\\ \t\r\n"):
        return False
    if authority.startswith("["):
        end = authority.find("]")
        if end == -1:
            return False
        host = authority[1:end]
        rest = authority[end + 1:]
        try:
            ip = ipaddress.IPv6Address(host)
        except ValueError:
            return False
        if ip.version != 6 or host != host.lower():
            return False
        if rest and not rest.startswith(":"):
            return False
        port_part = rest
    else:
        if ":" in authority:
            host, digits = authority.rsplit(":", 1)
            port_part = ":" + digits
        else:
            host, port_part = authority, ""
        if not HOST_RE.fullmatch(host):
            return False
    if port_part:
        digits = port_part[1:]
        if not digits or digits[0] == "0" or not digits.isdigit():
            return False
        port = int(digits)
        if port < 1 or port > 65535 or port == 443:
            return False
    return True


def parse_origins(raw: str) -> list[str]:
    if not raw:
        return []
    entries = [entry.strip() for entry in raw.split(",")]
    if any(not entry for entry in entries):
        return []
    return entries


def top_block(text: str, key: str) -> str:
    lines = text.splitlines()
    start = None
    for index, line in enumerate(lines):
        if re.match(rf"^{re.escape(key)}:", line):
            start = index
            break
    if start is None:
        return ""
    out = [lines[start]]
    for line in lines[start + 1:]:
        if line and not line[0].isspace() and not line.startswith("#"):
            break
        out.append(line)
    return "\n".join(out)


def service_blocks(text: str) -> dict[str, str]:
    lines = text.splitlines()
    blocks: dict[str, list[str]] = {}
    in_services = False
    current: str | None = None
    for line in lines:
        if re.match(r"^services:\s*$", line):
            in_services = True
            current = None
            continue
        if not in_services:
            continue
        if line and not line[0].isspace() and not line.startswith("#"):
            break
        match = re.match(r"^  ([A-Za-z0-9_.-]+):\s*$", line)
        if match:
            current = match.group(1)
            blocks[current] = []
            continue
        if current is not None:
            blocks[current].append(line)
    return {name: "\n".join(body) for name, body in blocks.items()}


def effective_service_block(text: str, name: str) -> str:
    body = service_blocks(text).get(name, "")
    if "<<: *engine" in body:
        return top_block(text, "x-engine") + "\n" + body
    return body


def has_line(block: str, key: str, value: str) -> bool:
    pattern = rf"^\s*{re.escape(key)}:\s*{re.escape(value)}\s*$"
    return re.search(pattern, block, re.M) is not None


def parse_ports_raw(block: str) -> list[str]:
    ports: list[str] = []
    in_ports = False
    ports_indent = 0
    for line in block.splitlines():
        stripped = line.strip()
        if not in_ports:
            match = re.match(r"^(\s*)ports:\s*$", line)
            if match:
                in_ports = True
                ports_indent = len(match.group(1))
            continue
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip())
        if indent <= ports_indent:
            break
        match = re.match(r"^\s*-\s*[\"']?([^\"'\s]+)[\"']?\s*$", line)
        if match:
            ports.append(match.group(1))
    return ports


def write_env_file(directory: Path, name: str, values: dict[str, str]) -> Path:
    path = directory / name
    path.write_text(
        "".join(f"{key}={value}\n" for key, value in values.items()),
        encoding="utf-8",
    )
    return path


def clean_child_env(example_keys: set[str]) -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key not in example_keys and not key.startswith("COMPOSE_")
    }


def run_docker_compose(
    compose_path: Path,
    env_path: Path,
    child_env: dict[str, str],
    *extra: str,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            DOCKER or "docker",
            "compose",
            "-f",
            str(compose_path.relative_to(ROOT)),
            "--env-file",
            str(env_path),
            *extra,
        ],
        cwd=ROOT,
        env=child_env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def volume_entries(service: dict) -> list[dict]:
    entries = []
    for volume in service.get("volumes", []) or []:
        if isinstance(volume, dict):
            entries.append(volume)
        else:
            entries.append({"raw": str(volume)})
    return entries


def main() -> int:
    prod_compose = PROD_COMPOSE_PATH.read_text(encoding="utf-8")
    root_compose = ROOT_COMPOSE_PATH.read_text(encoding="utf-8")
    env_text = ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    readme_text = README_PATH.read_text(encoding="utf-8")
    main_go = MAIN_GO_PATH.read_text(encoding="utf-8")

    # --- production.env.example -------------------------------------------------
    try:
        example_env = parse_env(ENV_EXAMPLE_PATH)
    except ValueError as error:
        check("production.env.example parses", False, str(error))
        example_env = {}

    check(
        "production.env.example has all required variables",
        all(example_env.get(key) for key in REQUIRED_VARS),
        str([key for key in REQUIRED_VARS if not example_env.get(key)]),
    )
    check(
        "production.env.example has no forbidden domain strings",
        not has_forbidden(env_text),
        str(has_forbidden(env_text)),
    )
    check(
        "production.env.example is not tied to a product domain",
        "example.com" in example_env.get("CORS_ALLOWED_ORIGINS", "")
        and "example.com" in example_env.get("WS_ALLOWED_ORIGINS", ""),
    )

    total_open = 0
    for role, prefix in (("api", "API"), ("worker", "WORKER"), ("edge", "EDGE")):
        open_key = f"{prefix}_DB_MAX_OPEN_CONNS"
        idle_key = f"{prefix}_DB_MAX_IDLE_CONNS"
        lifetime_key = f"{prefix}_DB_CONN_MAX_LIFETIME"
        idle_time_key = f"{prefix}_DB_CONN_MAX_IDLE_TIME"
        open_raw = example_env.get(open_key, "")
        idle_raw = example_env.get(idle_key, "")
        valid_ints = (
            open_raw.isdigit()
            and idle_raw.isdigit()
            and int(open_raw) >= 1
            and int(idle_raw) >= 0
        )
        check(
            f"production.env.example {role} idle == open pool size",
            valid_ints and int(idle_raw) == int(open_raw),
            f"{open_key}={open_raw!r} {idle_key}={idle_raw!r}",
        )
        if open_raw.isdigit():
            total_open += int(open_raw)
        check(
            f"production.env.example {role} pool durations are positive Go durations",
            parse_positive_go_duration(example_env.get(lifetime_key, ""))
            and parse_positive_go_duration(example_env.get(idle_time_key, "")),
            f"{lifetime_key}={example_env.get(lifetime_key)!r} "
            f"{idle_time_key}={example_env.get(idle_time_key)!r}",
        )
    check(
        "production.env.example total max open connections <= 70",
        total_open <= 70,
        f"total={total_open}",
    )

    for key in ("CORS_ALLOWED_ORIGINS", "WS_ALLOWED_ORIGINS"):
        origins = parse_origins(example_env.get(key, ""))
        check(
            f"production.env.example {key} has canonical https origins",
            bool(origins)
            and all(is_canonical_https_origin(origin) for origin in origins)
            and len(origins) == len(set(origins)),
            f"{key}={example_env.get(key)!r}",
        )

    # --- production compose static invariants -----------------------------------
    check(
        "production compose has no forbidden domain strings",
        not has_forbidden(prod_compose),
        str(has_forbidden(prod_compose)),
    )
    check(
        "production README has no forbidden domain strings",
        not has_forbidden(readme_text),
        str(has_forbidden(readme_text)),
    )
    check(
        "production README documents proxy, pool, origin, Redis, key rotation, and v5 upgrade",
        all(
            phrase in readme_text
            for phrase in (
                "127.0.0.1",
                "Upgrade",
                "DB_MAX_IDLE_CONNS == DB_MAX_OPEN_CONNS",
                "CORS_ALLOWED_ORIGINS",
                "WS_ALLOWED_ORIGINS",
                "user default off",
                "key rotation",
                "Schema v5",
            )
        ),
    )

    prod_missing = [
        var
        for var in REQUIRED_VARS
        if not re.search(rf"\$\{{{re.escape(var)}:\?[^}}]+\}}", prod_compose)
    ]
    prod_non_failclosed = [
        var
        for var in REQUIRED_VARS
        if re.search(rf"\$\{{{re.escape(var)}(?:(?:-[^}}]*)|(?::-[^}}]*)|)\}}", prod_compose)
    ]
    check(
        "production compose declares fail-closed required variables",
        not prod_missing and not prod_non_failclosed,
        f"missing={prod_missing} non_failclosed={prod_non_failclosed}",
    )
    check(
        "production compose uses MESSAGING_IMAGE for all engine services",
        "${MESSAGING_IMAGE:?set MESSAGING_IMAGE}" in prod_compose
        and all(
            "image: ${MESSAGING_IMAGE:?set MESSAGING_IMAGE}"
            in effective_service_block(prod_compose, name)
            for name in ("migrate", "api", "worker", "edge")
        ),
    )
    check(
        "production compose mounts the shared database role init script",
        "../init-db.sh:/docker-entrypoint-initdb.d/01-role.sh:ro" in prod_compose,
    )

    # Pinned PostgreSQL and Redis digests match the root development compose file.
    root_db = re.search(r"^\s+image:\s*(postgres:[^\s]+)\s*$", root_compose, re.M)
    root_redis = re.search(r"^\s+image:\s*(redis:[^\s]+)\s*$", root_compose, re.M)
    prod_db = re.search(
        r"^\s+image:\s*(postgres:[^\s]+)\s*$",
        service_blocks(prod_compose).get("db", ""),
        re.M,
    )
    prod_redis = re.search(
        r"^\s+image:\s*(redis:[^\s]+)\s*$",
        service_blocks(prod_compose).get("redis", ""),
        re.M,
    )
    digest_re = re.compile(r"^[^@\s]+@sha256:[0-9a-f]{64}$")
    check(
        "production compose pins postgres and redis digests matching root compose",
        bool(root_db and root_redis and prod_db and prod_redis)
        and digest_re.fullmatch(root_db.group(1)) is not None
        and digest_re.fullmatch(root_redis.group(1)) is not None
        and prod_db.group(1) == root_db.group(1)
        and prod_redis.group(1) == root_redis.group(1),
        f"root=({root_db.group(1) if root_db else None}, "
        f"{root_redis.group(1) if root_redis else None}) "
        f"prod=({prod_db.group(1) if prod_db else None}, "
        f"{prod_redis.group(1) if prod_redis else None})",
    )

    # Role defaults enforce idle == open with bounded total headroom.
    for role, (prefix, expected_open, expected_idle, expected_lifetime, expected_idle_time) in ROLE_POOL_DEFAULTS.items():
        block = effective_service_block(prod_compose, role)
        checks = {
            "DB_MAX_OPEN_CONNS": f"${{{prefix}_DB_MAX_OPEN_CONNS:-{expected_open}}}",
            "DB_MAX_IDLE_CONNS": f"${{{prefix}_DB_MAX_IDLE_CONNS:-{expected_idle}}}",
            "DB_CONN_MAX_LIFETIME": f"${{{prefix}_DB_CONN_MAX_LIFETIME:-{expected_lifetime}}}",
            "DB_CONN_MAX_IDLE_TIME": f"${{{prefix}_DB_CONN_MAX_IDLE_TIME:-{expected_idle_time}}}",
        }
        check(
            f"production compose {role} pool defaults ({expected_open}/{expected_idle})",
            all(has_line(block, key, value) for key, value in checks.items()),
        )

    check(
        "production compose migrate carries no pool overrides",
        all(
            token not in service_blocks(prod_compose).get("migrate", "")
            for token in (
                "DB_MAX_OPEN_CONNS",
                "DB_MAX_IDLE_CONNS",
                "DB_CONN_MAX_LIFETIME",
                "DB_CONN_MAX_IDLE_TIME",
                "API_DB_",
                "WORKER_DB_",
                "EDGE_DB_",
            )
        ),
    )

    # Redis ACL: exact closed set of four user lines (no escalation, no test users).
    expected_raw_acl_users = [
        "user default off",
        "user worker on >$$REDIS_PASSWORD &messaging:v1:app:$$APP_ID:conv:* -@all +ping +publish",
        "user edge on >$$REDIS_EDGE_PASSWORD resetchannels &messaging:v1:app:$$APP_ID:conv:* -@all +ping +subscribe +unsubscribe",
        "user monitor on >$$REDIS_MONITOR_PASSWORD -@all +ping +info +pubsub",
    ]
    redis_effective = effective_service_block(prod_compose, "redis")
    raw_acl_users = [
        " ".join(line.strip().split())
        for line in redis_effective.splitlines()
        if re.match(r"^\s*user\s+", line)
    ]
    check(
        "production Redis ACL matches exact closed user list",
        raw_acl_users == expected_raw_acl_users,
        f"got={raw_acl_users!r}",
    )
    check(
        "production Redis ACL has no testsub or testedge users",
        not re.search(r"\btest(?:sub|edge)\b", prod_compose, re.I),
    )
    check(
        "production Redis service receives APP_ID environment",
        has_line(redis_effective, "APP_ID", "${APP_ID:?set APP_ID}"),
    )

    # Security hardening and exposed surfaces.
    check(
        "production compose never enables privileged containers",
        re.search(r"^\s*privileged:\s*true\s*$", prod_compose, re.M) is None,
    )
    security_services = ("api", "worker", "edge", "migrate", "redis")
    for name in security_services:
        block = effective_service_block(prod_compose, name)
        check(
            f"production compose {name} read_only, cap_drop ALL, no-new-privileges",
            has_line(block, "read_only", "true")
            and re.search(r"^\s*cap_drop:\s*$", block, re.M) is not None
            and re.search(r"^\s*-\s*ALL\s*$", block, re.M) is not None
            and re.search(r"^\s*-\s*no-new-privileges:true\s*$", block, re.M) is not None,
        )

    check(
        "production Redis runs unprivileged with tmpfs /data",
        has_line(effective_service_block(prod_compose, "redis"), "user", '"999:1000"')
        and "/data" in effective_service_block(prod_compose, "redis"),
    )
    check(
        "production db and redis publish no host ports",
        "ports:" not in service_blocks(prod_compose).get("db", "")
        and "ports:" not in service_blocks(prod_compose).get("redis", ""),
    )
    for name in ("api", "worker", "edge"):
        ports = parse_ports_raw(service_blocks(prod_compose).get(name, ""))
        check(
            f"production compose {name} binds only loopback ports",
            bool(ports) and all(port.startswith("127.0.0.1:") for port in ports),
            str(ports),
        )
    check(
        "production compose mounts PUBLIC_KEYS_FILE read-only into api and edge",
        prod_compose.count('"${PUBLIC_KEYS_FILE:?set PUBLIC_KEYS_FILE}:/public.json:ro"') == 2
        and all(
            any(
                "PUBLIC_KEYS_FILE" in str(entry)
                and "/public.json" in str(entry)
                for entry in service_blocks(prod_compose).get(name, "").splitlines()
            )
            for name in ("api", "edge")
        ),
    )
    check(
        "production compose worker stop_grace_period 12s and edge 15s",
        has_line(service_blocks(prod_compose).get("worker", ""), "stop_grace_period", "12s")
        and has_line(service_blocks(prod_compose).get("edge", ""), "stop_grace_period", "15s"),
    )

    # --- root compose role-prefixed empty-default passthroughs -----------------
    root_services = service_blocks(root_compose)
    engine = top_block(root_compose, "x-engine")
    engine_env_match = re.search(r"^(\s*)environment:\s*&engine-env\s*$", engine, re.M)
    if engine_env_match:
        env_indent = len(engine_env_match.group(1))
        env_lines = engine.splitlines()
        env_start = next(
            i for i, line in enumerate(env_lines) if line.strip() == "environment: &engine-env"
        )
        engine_env = [env_lines[env_start]]
        for line in env_lines[env_start + 1:]:
            if line.strip() and len(line) - len(line.lstrip()) <= env_indent:
                break
            engine_env.append(line)
        engine_env_text = "\n".join(engine_env)
    else:
        engine_env_text = ""

    check(
        "root compose engine-env anchor has no DB pool overrides",
        bool(engine_env_match)
        and all(
            token not in engine_env_text
            for token in (
                "DB_MAX_OPEN_CONNS",
                "DB_MAX_IDLE_CONNS",
                "DB_CONN_MAX_LIFETIME",
                "DB_CONN_MAX_IDLE_TIME",
                "API_DB_",
                "WORKER_DB_",
                "EDGE_DB_",
            )
        ),
    )
    check(
        "root compose x-engine anchor has no role-prefixed pool passthroughs",
        all(
            token not in engine
            for token in (
                "API_DB_MAX_OPEN_CONNS",
                "API_DB_MAX_IDLE_CONNS",
                "API_DB_CONN_MAX_LIFETIME",
                "API_DB_CONN_MAX_IDLE_TIME",
                "WORKER_DB_MAX_OPEN_CONNS",
                "WORKER_DB_MAX_IDLE_CONNS",
                "WORKER_DB_CONN_MAX_LIFETIME",
                "WORKER_DB_CONN_MAX_IDLE_TIME",
                "EDGE_DB_MAX_OPEN_CONNS",
                "EDGE_DB_MAX_IDLE_CONNS",
                "EDGE_DB_CONN_MAX_LIFETIME",
                "EDGE_DB_CONN_MAX_IDLE_TIME",
            )
        ),
    )

    root_passthrough_pairs = {
        "api": "API",
        "worker": "WORKER",
        "edge": "EDGE",
    }
    for service, prefix in root_passthrough_pairs.items():
        block = root_services.get(service, "")
        expected = {
            "DB_MAX_OPEN_CONNS": f"${{{prefix}_DB_MAX_OPEN_CONNS:-}}",
            "DB_MAX_IDLE_CONNS": f"${{{prefix}_DB_MAX_IDLE_CONNS:-}}",
            "DB_CONN_MAX_LIFETIME": f"${{{prefix}_DB_CONN_MAX_LIFETIME:-}}",
            "DB_CONN_MAX_IDLE_TIME": f"${{{prefix}_DB_CONN_MAX_IDLE_TIME:-}}",
        }
        check(
            f"root compose {service} has empty-default {prefix}_DB_* passthroughs",
            all(has_line(block, key, value) for key, value in expected.items()),
        )
        check(
            f"root compose {service} has no other roles' pool passthroughs",
            all(
                f"{other}_DB_" not in block
                for other in ("API", "WORKER", "EDGE")
                if other != prefix
            ),
        )

    migrate_block = root_services.get("migrate", "")
    check(
        "root compose migrate has no pool passthroughs",
        all(
            token not in migrate_block
            for token in (
                "DB_MAX_OPEN_CONNS",
                "DB_MAX_IDLE_CONNS",
                "DB_CONN_MAX_LIFETIME",
                "DB_CONN_MAX_IDLE_TIME",
                "API_DB_",
                "WORKER_DB_",
                "EDGE_DB_",
            )
        ),
    )
    check(
        "root compose has exactly 12 role-prefixed passthrough references",
        all(
            root_compose.count(f"${{{prefix}_DB_{field}:-}}") == 1
            for prefix in ("API", "WORKER", "EDGE")
            for field in (
                "MAX_OPEN_CONNS",
                "MAX_IDLE_CONNS",
                "CONN_MAX_LIFETIME",
                "CONN_MAX_IDLE_TIME",
            )
        ),
    )

    # --- cmd/messaging/main.go pool defaults remain untouched ------------------
    expected_constants = {
        "defaultMaxOpenConns": r"16",
        "defaultMaxIdleConns": r"4",
        "defaultConnMaxLifetime": r"30 \* time\.Minute",
        "defaultConnMaxIdleTime": r"5 \* time\.Minute",
        "defaultWorkerMaxOpenConns": r"4",
        "defaultWorkerMaxIdleConns": r"2",
        "defaultEdgeMaxOpenConns": r"12",
        "defaultEdgeMaxIdleConns": r"4",
    }
    check(
        "cmd/messaging/main.go pool default constants are untouched",
        all(
            re.search(rf"\b{re.escape(name)}\s*=\s*{value}\b", main_go)
            for name, value in expected_constants.items()
        ),
    )
    check(
        "cmd/messaging/main.go reads the four DB pool environment variables",
        all(
            f'"{key}"' in main_go
            for key in (
                "DB_MAX_OPEN_CONNS",
                "DB_MAX_IDLE_CONNS",
                "DB_CONN_MAX_LIFETIME",
                "DB_CONN_MAX_IDLE_TIME",
            )
        ),
    )

    # --- docker compose rendering (when Docker is available) -------------------
    if DOCKER:
        example_keys = set(example_env.keys())
        child_env = clean_child_env(example_keys)
        required_env = {key: example_env[key] for key in REQUIRED_VARS if key in example_env}

        with tempfile.TemporaryDirectory(prefix="verify-production-") as tmp:
            tmpdir = Path(tmp)
            full_env_path = write_env_file(tmpdir, "valid.env", example_env)
            plain = run_docker_compose(PROD_COMPOSE_PATH, full_env_path, child_env, "config")
            check(
                "production compose renders with valid env",
                plain.returncode == 0,
                plain.stderr.strip(),
            )

            # Each :? required variable must fail closed when omitted.
            for missing_var in REQUIRED_VARS:
                if missing_var not in example_env:
                    check(f"production compose rejects missing {missing_var}", False, "absent from example")
                    continue
                reduced = dict(example_env)
                del reduced[missing_var]
                missing_path = write_env_file(tmpdir, f"missing-{missing_var}.env", reduced)
                proc = run_docker_compose(PROD_COMPOSE_PATH, missing_path, child_env, "config")
                check(
                    f"production compose rejects missing {missing_var}",
                    proc.returncode != 0,
                    f"rc={proc.returncode}",
                )

            # Render using only required variables so pool defaults are exercised.
            defaults_env_path = write_env_file(tmpdir, "defaults.env", required_env)
            rendered = run_docker_compose(
                PROD_COMPOSE_PATH,
                defaults_env_path,
                child_env,
                "config",
                "--format",
                "json",
            )
            check(
                "production compose renders JSON for structural checks",
                rendered.returncode == 0,
                rendered.stderr.strip(),
            )
            if rendered.returncode == 0:
                try:
                    config = json.loads(rendered.stdout)
                except json.JSONDecodeError as error:
                    check("production compose JSON output parses", False, str(error))
                    config = {}
                services = config.get("services", {})
                check(
                    "production compose defines db, redis, migrate, api, worker, edge",
                    set(services) == {"db", "redis", "migrate", "api", "worker", "edge"},
                    str(sorted(services)),
                )
                for role, (prefix, expected_open, expected_idle, expected_lifetime, expected_idle_time) in ROLE_POOL_DEFAULTS.items():
                    env = services.get(role, {}).get("environment", {}) or {}
                    check(
                        f"rendered production {role} defaults idle == open ({expected_open}/{expected_idle})",
                        str(env.get("DB_MAX_OPEN_CONNS")) == expected_open
                        and str(env.get("DB_MAX_IDLE_CONNS")) == expected_idle,
                        f"env open={env.get('DB_MAX_OPEN_CONNS')!r} idle={env.get('DB_MAX_IDLE_CONNS')!r}",
                    )
                    check(
                        f"rendered production {role} default durations",
                        str(env.get("DB_CONN_MAX_LIFETIME")) == expected_lifetime
                        and str(env.get("DB_CONN_MAX_IDLE_TIME")) == expected_idle_time,
                    )
                redis = services.get("redis", {})
                check(
                    "rendered production redis has APP_ID from env",
                    redis.get("environment", {}).get("APP_ID") == required_env.get("APP_ID"),
                )
                rendered_redis_cmd = "\n".join(str(part) for part in (redis.get("command", []) or []))
                rendered_acl_users = [
                    " ".join(line.strip().split())
                    for line in rendered_redis_cmd.splitlines()
                    if re.match(r"^\s*user\s+", line)
                ]
                check(
                    "rendered production redis ACL matches exact closed user list",
                    rendered_acl_users == expected_raw_acl_users,
                    f"got={rendered_acl_users!r}",
                )
                check(
                    "rendered production redis has no test users",
                    not re.search(
                        r"\btest(?:sub|edge)\b",
                        rendered_redis_cmd,
                        re.I,
                    ),
                )
                check(
                    "rendered production services never set privileged: true",
                    all(
                        not service.get("privileged")
                        for service in services.values()
                    ),
                )
                for name in security_services:
                    service = services.get(name, {})
                    check(
                        f"rendered production {name} hardening flags hold",
                        service.get("read_only") is True
                        and service.get("cap_drop") == ["ALL"]
                        and "no-new-privileges:true" in (service.get("security_opt") or []),
                        str(
                            {
                                "read_only": service.get("read_only"),
                                "cap_drop": service.get("cap_drop"),
                                "security_opt": service.get("security_opt"),
                            }
                        ),
                    )
                check(
                    "rendered production redis user/tmpfs hold",
                    str(services.get("redis", {}).get("user")) == "999:1000"
                    and any(
                        "/data" in entry
                        for entry in (
                            services.get("redis", {}).get("tmpfs", []) or []
                        )
                    ),
                )
                check(
                    "rendered production db and redis have no ports",
                    not (services.get("db", {}).get("ports") or [])
                    and not (services.get("redis", {}).get("ports") or []),
                )
                for name in ("api", "worker", "edge"):
                    ports = services.get(name, {}).get("ports", []) or []
                    check(
                        f"rendered production {name} ports are loopback-only",
                        bool(ports)
                        and all(
                            isinstance(port, dict) and port.get("host_ip") == "127.0.0.1"
                            for port in ports
                        ),
                        str(ports),
                    )
                for name in ("migrate", "api", "worker", "edge"):
                    check(
                        f"rendered production {name} image comes from MESSAGING_IMAGE",
                        services.get(name, {}).get("image") == required_env.get("MESSAGING_IMAGE"),
                        str(services.get(name, {}).get("image")),
                    )
                for name in ("api", "edge"):
                    volumes = volume_entries(services.get(name, {}))
                    check(
                        f"rendered production {name} mounts PUBLIC_KEYS_FILE at /public.json:ro",
                        any(
                            entry.get("target") == "/public.json"
                            and entry.get("read_only") is True
                            and entry.get("source") == required_env.get("PUBLIC_KEYS_FILE")
                            for entry in volumes
                        ),
                        str(volumes),
                    )
                db_volumes = volume_entries(services.get("db", {}))
                check(
                    "rendered production db mounts init-db.sh",
                    any(
                        entry.get("target") == "/docker-entrypoint-initdb.d/01-role.sh"
                        and entry.get("read_only") is True
                        and str(entry.get("source", "")).endswith("/deployments/init-db.sh")
                        for entry in db_volumes
                    ),
                    str(db_volumes),
                )
                check(
                    "rendered production stop grace periods hold",
                    str(services.get("worker", {}).get("stop_grace_period")) == "12s"
                    and str(services.get("edge", {}).get("stop_grace_period")) == "15s",
                    f"worker={services.get('worker', {}).get('stop_grace_period')!r} "
                    f"edge={services.get('edge', {}).get('stop_grace_period')!r}",
                )

            # Root development compose renders cleanly with empty pool overrides.
            dev_values = {
                "DB_ADMIN_PASSWORD": "verify-db-admin-password",
                "MESSAGING_PASSWORD": "verify-messaging-password",
                "REDIS_PASSWORD": "verify-redis-password",
                "REDIS_TEST_PASSWORD": "verify-redis-test-password",
                "REDIS_EDGE_PASSWORD": "verify-redis-edge-password",
                "REDIS_MONITOR_PASSWORD": "verify-redis-monitor-password",
            }
            dev_env_path = write_env_file(tmpdir, "dev.env", dev_values)
            dev_proc = run_docker_compose(
                ROOT_COMPOSE_PATH,
                dev_env_path,
                clean_child_env(set(dev_values) | set(example_env)),
                "config",
            )
            check(
                "root compose renders cleanly with empty pool overrides",
                dev_proc.returncode == 0,
                dev_proc.stderr.strip(),
            )
            dev_json = run_docker_compose(
                ROOT_COMPOSE_PATH,
                dev_env_path,
                clean_child_env(set(dev_values) | set(example_env)),
                "config",
                "--format",
                "json",
            )
            if dev_json.returncode == 0:
                try:
                    dev_services = json.loads(dev_json.stdout).get("services", {})
                except json.JSONDecodeError:
                    dev_services = {}
                empty_ok = True
                detail = ""
                for role in ("api", "worker", "edge"):
                    env = dev_services.get(role, {}).get("environment", {}) or {}
                    for key in (
                        "DB_MAX_OPEN_CONNS",
                        "DB_MAX_IDLE_CONNS",
                        "DB_CONN_MAX_LIFETIME",
                        "DB_CONN_MAX_IDLE_TIME",
                    ):
                        if key not in env or env.get(key) != "":
                            empty_ok = False
                            detail = f"{role}.{key}={env.get(key, '<missing>')!r}"
                check(
                    "rendered root compose empty pool overrides fall back to Go defaults",
                    empty_ok,
                    detail,
                )
    else:
        print("SKIP docker compose rendering checks: docker not found on PATH")

    failures = 0
    for name, ok, detail in results:
        if ok:
            print(f"PASS {name}")
        else:
            failures += 1
            suffix = f" — {detail}" if detail else ""
            print(f"FAIL {name}{suffix}")
    print(f"{len(results) - failures}/{len(results)} checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
