#!/usr/bin/env python3
"""Deploy the split roles onto a journaled F3.2 cluster and run one trial.

The driver never holds provider credentials itself: it reuses the lab
journal written by ``freestyle.py`` and accepts the API key file on the
command line. Secret material for the guests is generated once into the
private directory with mode 0600 and never leaves it except to the guest
that needs it.

    cluster.py deploy  --key-file KEY --journal DIR
    cluster.py route   --key-file KEY --journal DIR
    cluster.py status  --key-file KEY --journal DIR
    cluster.py reset   --key-file KEY --journal DIR
    cluster.py trial   --key-file KEY --journal DIR \
                       [--plan PLAN] [--cell C|D] [--rep N] [--seed N] \
                       [--run-kind functional|pilot|accepted_candidate]
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import os
import secrets
import shutil
import subprocess
import sys
import tarfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import freestyle  # noqa: E402
from trial import KINDS as TRIAL_KINDS, validate_plan as validate_trial_plan  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
CLUSTER_DIR = Path("deployments/cluster")
REMOTE = "/tmp/f32"
PROXY_PORT = 18080
SECRET_KEYS = (
    "DB_ADMIN_PASSWORD",
    "MESSAGING_PASSWORD",
    "REDIS_PASSWORD",
    "REDIS_TEST_PASSWORD",
    "REDIS_EDGE_PASSWORD",
    "REDIS_MONITOR_PASSWORD",
)
TOKEN_ISSUER = "local-dev"
APP_ID = "demo"


def fail(message: str) -> "NoReturn":  # type: ignore[valid-type]
    raise SystemExit(message)


def write_private(path: Path, content: str) -> None:
    """Write a private file explicitly, because the tree has a default ACL."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.exists():
        path.write_text(content, encoding="utf-8")
    else:
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w",
                       encoding="utf-8") as out:
            out.write(content)
    os.chmod(path, 0o600)


def parse_env(path: Path) -> dict[str, str]:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.partition("=")
            values[name] = value
    return values


def ensure_secrets(private: Path) -> dict[str, str]:
    path = private / "cluster.env"
    if path.exists():
        return parse_env(path)
    values = {name: secrets.token_hex(24) for name in SECRET_KEYS}
    write_private(path, "".join(f"{name}={value}\n" for name, value in values.items()))
    return values


def role_files(private: Path, state: dict, image: str,
               ingress_image: str) -> dict[str, dict[str, Path]]:
    """Render one env file per role and list what each guest receives."""
    values = ensure_secrets(private)
    guests = state["guest_specs"]
    db_host = guests["postgres"]["private_ipv4"]
    redis_host = guests["redis"]["private_ipv4"]
    edge_ws = f"{guests['edge']['private_ipv4']}:8092"
    common = {
        "TOKEN_ISSUER": TOKEN_ISSUER,
        "APP_ID": APP_ID,
        "ENGINE_IMAGE": image,
        "DB_HOST": db_host,
        "REDIS_HOST": redis_host,
    }
    render = {
        "postgres": {"DB_BIND": guests["postgres"]["private_ipv4"],
                     "DB_ADMIN_PASSWORD": values["DB_ADMIN_PASSWORD"],
                     "MESSAGING_PASSWORD": values["MESSAGING_PASSWORD"]},
        "redis": {"REDIS_BIND": guests["redis"]["private_ipv4"],
                  **{key: values[key] for key in
                     ("REDIS_PASSWORD", "REDIS_TEST_PASSWORD",
                      "REDIS_EDGE_PASSWORD", "REDIS_MONITOR_PASSWORD")}},
        "api": {**common, "INGRESS_IMAGE": ingress_image,
                "MESSAGING_PASSWORD": values["MESSAGING_PASSWORD"],
                "REDIS_PASSWORD": values["REDIS_PASSWORD"],
                "EDGE_WS_URL": f"http://{edge_ws}",
                # The managed route, not the VPC rule, admits this port:
                # it arrives over the guest's public path.
                "PROXY_BIND": "0.0.0.0"},
        "edge": {**common, "MESSAGING_PASSWORD": values["MESSAGING_PASSWORD"],
                 "REDIS_EDGE_PASSWORD": values["REDIS_EDGE_PASSWORD"],
                 "EDGE_BIND": guests["edge"]["private_ipv4"]},
    }
    files = {}
    for role, env in render.items():
        env_path = private / f"{role}.env"
        write_private(env_path, "".join(f"{name}={value}\n" for name, value in env.items()))
        files[role] = {
            "compose": ROOT / CLUSTER_DIR / f"compose.{role}.yaml",
            "env": env_path,
        }
    files["postgres"]["init"] = ROOT / "deployments/init-db.sh"
    for role in ("api", "edge"):
        files[role]["public"] = ROOT / ".local/issuer/public.json"

    # Role-local telemetry credentials: the monitor user is read-only, and
    # the collector never writes a credential into its output.
    pg_dsn = (f"postgres://messaging:{values['MESSAGING_PASSWORD']}@{db_host}:5432"
              f"/messaging?sslmode=disable&connect_timeout=5")
    redis_url = f"redis://monitor:{values['REDIS_MONITOR_PASSWORD']}@{redis_host}:6379/0"
    telemetry = {
        "api": {"F3_PG_DSN": pg_dsn, "F3_REDIS_URL": redis_url},
        "edge": {"F3_PG_DSN": pg_dsn, "F3_REDIS_URL": redis_url},
        "postgres": {"F3_PG_DSN": pg_dsn},
        "redis": {"F3_REDIS_URL": redis_url},
    }
    for role, env in telemetry.items():
        path = private / f"telemetry-{role}.env"
        write_private(path, "".join(f"{name}={value}\n" for name, value in env.items()))
        files[role]["telemetry_env"] = path
    return files


def build_image(tag: str) -> Path:
    """Build one engine image and cache its archive against binary and tag.

    The archive is reused only while both the static binary and the tag
    are unchanged, so a rebuilt engine cannot be shipped as a stale image
    and a cached archive cannot carry the wrong repository tag.
    """
    image_dir = ROOT / ".local/image"
    binary = image_dir / "messaging"
    if not binary.is_file():
        fail("build the engine binary first: bash scripts/prepare.sh")
    identity = f"{hashlib.sha256(binary.read_bytes()).hexdigest()} {tag}\n"
    archive = ROOT / ".local/f32-engine-image.tar.gz"
    stamp = ROOT / ".local/f32-engine-image.sha256"
    cached = stamp.exists() and stamp.read_text() == identity and archive.exists()
    if not cached:
        subprocess.run(["docker", "build", "-q", "-t", tag, "-f",
                        str(ROOT / "deployments/Dockerfile"), str(image_dir)],
                       check=True, stdout=subprocess.DEVNULL)
        with archive.open("wb") as raw:
            save = subprocess.Popen(["docker", "save", tag], stdout=subprocess.PIPE)
            subprocess.run(["gzip", "-9"], stdin=save.stdout, stdout=raw, check=True)
            save.wait()
            if save.returncode != 0:
                fail("docker save failed")
        stamp.write_text(identity, encoding="utf-8")
    os.chmod(archive, 0o600)
    os.chmod(stamp, 0o600)
    return archive


def execute(api: freestyle.Freestyle, state: dict, role: str, script: str,
            timeout: int = 280) -> dict:
    vm = state["vms"][role]["id"]
    result = api.call("POST", f"/v5/vms/{vm}/exec-await", {
        "command": "bash -s",
        "stdin": base64.b64encode(script.encode()).decode(),
        "timeoutMs": timeout * 1000,
    }, timeout=timeout + 5)
    if result.get("statusCode"):
        detail = (result.get("stderr") or result.get("stdout") or "").strip()[-400:]
        fail(f"{role} command failed ({result['statusCode']}): {detail}")
    return result


def upload(api: freestyle.Freestyle, state: dict, role: str, source: Path,
           destination: str, mode: int = 0o600) -> None:
    vm = state["vms"][role]["id"]
    payload = source.read_bytes()
    api.call("PUT", f"/v5/vms/{vm}/fs/write", {
        "path": destination,
        "content": base64.b64encode(payload).decode(),
        "encoding": "base64",
        "mode": mode,
        "sha256": hashlib.sha256(payload).hexdigest(),
    }, timeout=300)


def compose(role: str, action: str) -> str:
    return (f"cd {REMOTE}/cluster && docker compose --env-file {role}.env "
            f"-p f32-{role} -f compose.{role}.yaml {action}")


def wait_service(api: freestyle.Freestyle, state: dict, role: str, service: str,
                 healthy: bool = True, attempts: int = 40) -> str:
    script = f"""
set -u
cid=$({compose(role, f"ps -q {service}")} 2>/dev/null | head -1)
if [ -z "$cid" ]; then echo missing; exit 0; fi
docker inspect -f '{{{{.State.Status}}}} {{{{if .State.Health}}}}{{{{.State.Health.Status}}}}{{{{end}}}}' "$cid"
"""
    for _ in range(attempts):
        out = execute(api, state, role, script)["stdout"].strip()
        if out.startswith("running") and (not healthy or out.endswith("healthy")):
            return out
        if not out.startswith(("created", "restarting", "running", "")):
            break
        time.sleep(3)
    fail(f"{role}/{service} did not become healthy: {out}")


def wait_database(api: freestyle.Freestyle, state: dict, attempts: int = 60) -> None:
    """Wait past init-db.sh for a real application-role connection.

    The image's own healthcheck can report ready during the entrypoint's
    temporary init server, before the application role exists or before the
    final server is listening on TCP. The migration must not race it.
    """
    script = f"""
set -u
cid=$({compose('postgres', 'ps -q db')} 2>/dev/null | head -1)
if [ -z "$cid" ]; then echo missing; exit 0; fi
docker exec "$cid" sh -c 'PGPASSWORD="$MESSAGING_PASSWORD" psql -h 127.0.0.1 -U messaging -d messaging -tAc "select 1"' 2>/dev/null
"""
    for _ in range(attempts):
        out = execute(api, state, "postgres", script)["stdout"].strip()
        if out == "1":
            return
        time.sleep(2)
    fail(f"database never accepted the application role: {out}")


def take_ownership(api: freestyle.Freestyle, state: dict, role: str) -> None:
    """fs/write lands files owned by root; the exec user must be able to read them."""
    execute(api, state, role,
            f'set -eu; sudo -n chown -R "$(id -u):$(id -g)" {REMOTE}; '
            f'sudo -n chmod 700 {REMOTE}')


def go_binary() -> str:
    found = shutil.which("go")
    if found:
        return found
    cached = Path.home() / "go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin/go"
    if cached.exists():
        return str(cached)
    fail("no Go toolchain found for the ingress proxy")


def build_proxy_image(tag: str) -> Path:
    """Build the ingress proxy image once, cached against binary and tag."""
    source = ROOT / "deployments/cluster/proxy"
    binary = source / "f32proxy"
    # The runtime image is `scratch`: a cgo-linked binary would fail at
    # exec with ENOENT because the dynamic loader is absent.
    subprocess.run([go_binary(), "build", "-trimpath", "-ldflags=-s -w",
                    "-o", str(binary), "."], cwd=source, check=True,
                   env={**os.environ, "CGO_ENABLED": "0", "GOOS": "linux"})
    identity = f"{hashlib.sha256(binary.read_bytes()).hexdigest()} {tag}\n"
    archive = ROOT / ".local/f32-ingress-image.tar.gz"
    stamp = ROOT / ".local/f32-ingress-image.sha256"
    cached = stamp.exists() and stamp.read_text() == identity and archive.exists()
    if not cached:
        subprocess.run(["docker", "build", "-q", "-t", tag, "-f",
                        str(source / "Dockerfile"), str(source)],
                       check=True, stdout=subprocess.DEVNULL)
        with archive.open("wb") as raw:
            save = subprocess.Popen(["docker", "save", tag], stdout=subprocess.PIPE)
            subprocess.run(["gzip", "-9"], stdin=save.stdout, stdout=raw, check=True)
            save.wait()
            if save.returncode != 0:
                fail("docker save failed for the ingress proxy")
        stamp.write_text(identity, encoding="utf-8")
    os.chmod(archive, 0o600)
    os.chmod(stamp, 0o600)
    return archive


def deploy(api: freestyle.Freestyle, state: dict, private: Path) -> dict:
    tag = "f32-engine:lab"
    ingress_tag = "f32-ingress:lab"
    archive = build_image(tag)
    ingress_archive = build_proxy_image(ingress_tag)
    ingress_id = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", ingress_tag], text=True).strip()
    image_id = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", tag], text=True).strip()
    files = role_files(private, state, tag, ingress_tag)
    report = {"image": tag, "image_id": image_id, "guests": {}}

    base_images = {"postgres": ("postgres:15-alpine",),
                   "redis": ("redis:alpine",),
                   "api": (),
                   "edge": ()}
    for role, uploads in files.items():
        execute(api, state, role,
                f"set -eu; mkdir -p {REMOTE}/cluster {REMOTE}/deployments; chmod 700 {REMOTE}")
        for name, source in uploads.items():
            # Container-read artifacts must stay readable by the uid inside
            # the container; secrets and the image stay owner-only.
            if name == "init":
                destination, mode = f"{REMOTE}/init-db.sh", 0o644
            elif name == "public":
                destination, mode = f"{REMOTE}/cluster/{source.name}", 0o644
            else:
                destination, mode = f"{REMOTE}/cluster/{source.name}", 0o600
            upload(api, state, role, source, destination, mode)
        # Pull base images in their own call: a cold registry pull can
        # exceed the lifetime of one compose invocation.
        for image in base_images[role]:
            execute(api, state, role,
                    f"set -eu; docker image inspect {image} >/dev/null 2>&1 || docker pull -q {image}")
        upload(api, state, role, telemetry_archive(private), f"{REMOTE}/telemetry.tar.gz")
        take_ownership(api, state, role)
        execute(api, state, role,
                f"set -eu; mkdir -p {REMOTE}/telemetry-tool; "
                f"tar -xzf {REMOTE}/telemetry.tar.gz -C {REMOTE}/telemetry-tool")
        if role in ("api", "edge"):
            upload(api, state, role, archive, f"{REMOTE}/image.tar.gz")
            take_ownership(api, state, role)
            loaded = execute(api, state, role,
                             f"set -eu; docker load -i {REMOTE}/image.tar.gz >/dev/null; "
                             f"docker image inspect --format '{{{{.Id}}}}' {tag}")["stdout"].strip()
            if loaded != image_id:
                fail(f"{role} loaded image {loaded}, expected {image_id}")
            if role == "api":
                upload(api, state, role, ingress_archive, f"{REMOTE}/ingress.tar.gz")
                take_ownership(api, state, role)
                loaded = execute(api, state, role,
                                 f"set -eu; docker load -i {REMOTE}/ingress.tar.gz >/dev/null; "
                                 f"docker image inspect --format '{{{{.Id}}}}' {ingress_tag}")["stdout"].strip()
                if loaded != ingress_id:
                    fail(f"api loaded ingress image {loaded}, expected {ingress_id}")
        else:
            take_ownership(api, state, role)
        report["guests"][role] = {"files": sorted(uploads),
                                 "image": image_id if role in ("api", "edge") else None}

    # The generator runs no Compose project, but it does run the collector.
    execute(api, state, "generator",
            f"set -eu; mkdir -p {REMOTE}/telemetry-tool; chmod 700 {REMOTE}")
    upload(api, state, "generator", telemetry_archive(private),
           f"{REMOTE}/telemetry.tar.gz")
    take_ownership(api, state, "generator")
    execute(api, state, "generator",
            f"set -eu; tar -xzf {REMOTE}/telemetry.tar.gz -C {REMOTE}/telemetry-tool")

    execute(api, state, "postgres", f"set -eu\n{compose('postgres', 'up -d --remove-orphans')}")
    report["postgres"] = wait_service(api, state, "postgres", "db")
    wait_database(api, state)

    execute(api, state, "redis", f"set -eu\n{compose('redis', 'up -d --remove-orphans')}")
    report["redis"] = wait_service(api, state, "redis", "redis")

    execute(api, state, "api", f"set -eu\n{compose('api', 'up -d --remove-orphans')}")
    # A failed one-shot migration would otherwise surface only as an API
    # that never becomes healthy.
    migrated = execute(api, state, "api", f"""
set -u
cid=$({compose('api', 'ps -a -q migrate')} 2>/dev/null | head -1)
if [ -z "$cid" ]; then echo missing; exit 0; fi
docker inspect -f '{{{{.State.Status}}}} {{{{.State.ExitCode}}}}' "$cid"
""")["stdout"].strip()
    if migrated != "exited 0":
        log = execute(api, state, "api",
                      f"set -u\n{compose('api', 'logs --no-color --tail 20 migrate')} 2>&1 || true")
        fail(f"migration did not succeed: {migrated}\n{log['stdout'][-800:]}")
    report["migrate"] = migrated
    report["api"] = wait_service(api, state, "api", "api", healthy=False)
    report["worker"] = wait_service(api, state, "api", "worker", healthy=False)
    report["ingress"] = wait_service(api, state, "api", "ingress", healthy=False)
    # The proxy image is `scratch` and has no shell for a container
    # healthcheck, so readiness is polled from the host through its
    # loopback-only administration listener.
    probe = """
set -u
python3 -c 'import urllib.request
try:
    print(urllib.request.urlopen("http://127.0.0.1:8094/readyz", timeout=3).status)
except OSError as exc:
    print(type(exc).__name__)'
"""
    ready = ""
    for _ in range(30):
        ready = execute(api, state, "api", probe)["stdout"].strip()
        if ready == "200":
            break
        time.sleep(2)
    if ready != "200":
        fail(f"ingress proxy never reported ready: {ready}")
    report["proxy_ready"] = ready

    execute(api, state, "edge", f"set -eu\n{compose('edge', 'up -d --remove-orphans')}")
    report["edge"] = wait_service(api, state, "edge", "edge", healthy=False)

    # The proxy must reach the API on its own network and the edge across
    # the VPC. A 401 or 404 from the API proves the proxy path end to end;
    # an unreachable result does not.
    api_ip = state["guest_specs"]["api"]["private_ipv4"]
    edge_ip = state["guest_specs"]["edge"]["private_ipv4"]
    probe = f"""
set -u
python3 - <<PY
import socket, urllib.error, urllib.request
try:
    urllib.request.urlopen("http://{api_ip}:{PROXY_PORT}/v1/conversations", timeout=5)
    print("api_via_proxy 200")
except urllib.error.HTTPError as exc:
    print("api_via_proxy", exc.code)
except OSError:
    print("api_via_proxy unreachable")
try:
    socket.create_connection(("{edge_ip}", 8092), timeout=5).close()
    print("edge_via_vpc reachable")
except OSError as exc:
    print("edge_via_vpc", type(exc).__name__)
PY
"""
    report["proxy"] = execute(api, state, "api", probe)["stdout"].strip().splitlines()
    return report


def publish_route(api: freestyle.Freestyle, state: dict, journal: Path) -> dict:
    if state["tls"] is not None:
        return {"tls": "present", "domain": state["tls"]["domain"]}
    result = freestyle.publish_route(api, journal, state, PROXY_PORT)
    return {**result, "domain": state["tls"]["domain"]}


def status(api: freestyle.Freestyle, state: dict) -> dict:
    report = {}
    for role, services in (("postgres", ("db",)), ("redis", ("redis",)),
                           ("api", ("migrate", "api", "worker", "ingress")),
                           ("edge", ("edge",))):
        script = f"""
set -u
{compose(role, "ps --format '{{.Name}} {{.Status}}'")}
"""
        report[role] = execute(api, state, role, script)["stdout"].strip().splitlines()
    return report


def tar_bytes(members: list[tuple[Path, str]]) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as bundle:
        for source, arcname in members:
            bundle.add(source, arcname=arcname, recursive=True)
    return buffer.getvalue()


def https_status(domain: str, timeout: float = 5.0) -> int | None:
    """Return the HTTP status the managed route serves, or None if unready.

    The workstation may carry a proxy environment that does not admit the
    disposable lab domain, so measure it directly.
    """
    import ssl
    import urllib.error
    import urllib.request
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ssl.create_default_context()),
    )
    try:
        with opener.open(f"https://{domain}/v1/conversations", timeout=timeout) as reply:
            return reply.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except OSError:
        return None


TELEMETRY_ROLES = ("api", "edge", "postgres", "redis", "generator")


def telemetry_archive(private: Path) -> Path:
    source = ROOT / "scripts/f3.2/telemetry"
    archive = private / "telemetry.tar.gz"
    if not archive.exists():
        members = [(path, path.name) for path in sorted(source.glob("*.py"))]
        archive.write_bytes(tar_bytes(members))
        os.chmod(archive, 0o600)
    return archive


def start_telemetry(api: freestyle.Freestyle, state: dict, run_id: str,
                    cell: str, rep: int) -> None:
    for role in TELEMETRY_ROLES:
        alias = f"{state['prefix']}-{role}"
        clock = f"{run_id}/{role}/{alias}/monotonic"
        ops = {
            "api": "--ops worker=http://127.0.0.1:8091 --ops proxy=http://127.0.0.1:8094",
            "edge": "--ops edge=http://127.0.0.1:8093",
        }.get(role, "")
        service = ""
        if role in ("api", "edge", "postgres", "redis"):
            service = f"--service-env {REMOTE}/cluster/telemetry-{role}.env"
        script = f"""
set -eu
mkdir -p {REMOTE}/telemetry
rm -f {REMOTE}/telemetry/stop {REMOTE}/telemetry/{role}.jsonl {REMOTE}/telemetry/{role}.log
nohup python3 -B {REMOTE}/telemetry-tool/collector.py \
  --role {role} --clock-domain {clock} \
  --out {REMOTE}/telemetry/{role}.jsonl --stop-file {REMOTE}/telemetry/stop \
  --run-id {run_id} --cell {cell} --rep {rep} --host-alias {alias} \
  --interval 1 --duration 900 {ops} {service} \
  >{REMOTE}/telemetry/{role}.log 2>&1 &
printf 'started\\n'
"""
        execute(api, state, role, script)


def collect_telemetry(api: freestyle.Freestyle, state: dict, run_dir: Path,
                      run_id: str) -> dict:
    """Stop every collector and copy its JSONL into the run directory."""
    destination = run_dir / "telemetry"
    destination.mkdir(mode=0o700, exist_ok=True)
    report = {}
    for role in TELEMETRY_ROLES:
        script = f"""
set -u
touch {REMOTE}/telemetry/stop
for _ in $(seq 1 20); do
  pgrep -f 'telemetry-tool/collector.py' >/dev/null 2>&1 || break
  sleep 0.5
done
if [ -s {REMOTE}/telemetry/{role}.jsonl ]; then
  base64 -w0 {REMOTE}/telemetry/{role}.jsonl
else
  printf 'missing'
fi
"""
        payload = execute(api, state, role, script)["stdout"].strip()
        if payload == "missing":
            report[role] = "missing"
            continue
        data = base64.b64decode(payload)
        records = 0
        matching = 0
        for line in data.splitlines():
            if not line.strip():
                continue
            records += 1
            try:
                if json.loads(line).get("run_id") == run_id:
                    matching += 1
            except ValueError:
                pass
        if matching == 0:
            fail(f"{role} telemetry has no records for {run_id}")
        (destination / f"{role}.jsonl").write_bytes(data)
        report[role] = {"records": records, "run_records": matching,
                        "bytes": len(data)}
    return report


def probe_ready(api: freestyle.Freestyle, state: dict, role: str, url: str,
                attempts: int = 40) -> str:
    """Poll a role-local readiness endpoint and return its status."""
    script = f"""
set -u
python3 -c 'import urllib.error, urllib.request
try:
    print(urllib.request.urlopen("{url}", timeout=2).status)
except urllib.error.HTTPError as exc:
    print(exc.code)
except OSError as exc:
    print(type(exc).__name__)'
"""
    status = ""
    for _ in range(attempts):
        status = execute(api, state, role, script)["stdout"].strip()
        if status == "200":
            return status
        time.sleep(2)
    fail(f"{role} readiness at {url} never returned 200: {status}")


def reset(api: freestyle.Freestyle, state: dict, private: Path) -> dict:
    """Return the disposable lab to one measured starting state.

    The PostgreSQL volume is recreated, so ``init-db.sh`` runs again and
    every role credential is applied to an empty database. The one-shot
    migration is then applied before any long-lived consumer starts. Redis
    carries no persistence, so it needs no equivalent step, but api, worker
    and edge are recreated so no pool connection survives the reset.
    """
    report = {}

    # 1. Drop the database volume and start PostgreSQL from an empty one.
    execute(api, state, "postgres",
            f"set -eu\n{compose('postgres', 'down -v --remove-orphans')}")
    execute(api, state, "postgres",
            f"set -eu\n{compose('postgres', 'up -d --remove-orphans')}")
    report["postgres"] = wait_service(api, state, "postgres", "db")
    wait_database(api, state)

    # 2. Migrate the empty database synchronously. A one-off container
    #    returns the migration exit status directly.
    execute(api, state, "api",
            f"set -eu\n{compose('api', 'run --rm --no-deps migrate')}")
    report["migrate"] = "exited 0"

    # 3. Recreate the long-lived roles against the fresh database. The API
    #    verifies schema compatibility at startup, the worker checks DB and
    #    publish, and the edge checks DB and subscribe.
    execute(api, state, "api",
            f"set -eu\n{compose('api', 'up -d --force-recreate --no-deps api worker ingress')}")
    execute(api, state, "edge",
            f"set -eu\n{compose('edge', 'up -d --force-recreate --no-deps edge')}")
    report["api"] = wait_service(api, state, "api", "api", healthy=False)
    report["worker"] = wait_service(api, state, "api", "worker", healthy=False)
    report["ingress"] = wait_service(api, state, "api", "ingress", healthy=False)
    report["edge"] = wait_service(api, state, "edge", "edge", healthy=False)
    report["worker_ready"] = probe_ready(
        api, state, "api", "http://127.0.0.1:8091/readyz")
    report["proxy_ready"] = probe_ready(
        api, state, "api", "http://127.0.0.1:8094/readyz")
    report["edge_ready"] = probe_ready(
        api, state, "edge", "http://127.0.0.1:8093/readyz")
    return report


def new_run_id(private: Path, kind: str, cell: str, rep: int, seed: int) -> str:
    """Build a collision-free run ID from the trial identity and UTC time."""
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    base = f"f3.2-cluster-{kind}-{cell}-r{rep}-s{seed}-{stamp}"
    run_id = base
    suffix = 2
    while (private / "runs" / run_id).exists():
        run_id = f"{base}-{suffix}"
        suffix += 1
    return run_id


def trial(api: freestyle.Freestyle, state: dict, private: Path, journal: Path,
          plan_path: Path | None, cell: str, rep: int, seed: int,
          run_kind: str) -> dict:
    domain = state["tls"]["domain"] if state["tls"] else None
    if not domain:
        fail("publish the TLS route before running a trial")
    for _ in range(45):
        if https_status(domain):
            break
        time.sleep(2)
    else:
        fail(f"the managed route for {domain} never answered with a verified certificate")
    if plan_path is None:
        if run_kind != "functional":
            fail(f"--plan is required for a {run_kind} trial")
        plan = private / "plan-functional.json"
        if not plan.exists():
            write_private(plan, json.dumps({
                "schema_version": 1, "architecture": "A2", "run_kind": "functional",
                "readers": 4,
                "workload": {"arrival": "fixed", "offered_rate_per_second": 2,
                             "warmup_seconds": 1, "measure_seconds": 6, "drain_seconds": 4,
                             "payload_sizes": [128], "payload_mix": [1], "max_in_flight": 4,
                             "history_page_limit": 100, "fetch_retry_millis": 5,
                             "fetch_timeout_millis": 2000},
            }, indent=2) + "\n")
    else:
        plan = plan_path.resolve()
        if not plan.is_file():
            fail(f"plan does not exist: {plan}")
    document = json.loads(plan.read_bytes())
    validate_trial_plan(document)
    if document["run_kind"] != run_kind:
        fail(f"plan run_kind={document['run_kind']} does not match --run-kind={run_kind}")
    run_id = new_run_id(private, run_kind, cell, rep, seed)
    run_dir = private / "runs" / run_id
    run_dir.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    config = private / f"config-{run_id}.json"
    subprocess.run([
        sys.executable, "-B", str(ROOT / "scripts/f3.2/trial.py"), "prepare",
        "--plan", str(plan), "--run-id", run_id, "--cell", cell, "--rep", str(rep),
        "--seed", str(seed), "--run-dir", str(run_dir), "--private-config", str(config),
        "--issuer-dir", str(ROOT / ".local/issuer"),
        "--devissuer", str(ROOT / ".local/devissuer"),
        "--api", f"https://{domain}", "--websocket", f"wss://{domain}/v1/ws",
    ], check=True, env={**os.environ, "no_proxy": domain, "NO_PROXY": domain})

    f3load = ROOT / ".local/f3load"
    # trial.py treats its parent's parent as the repository root and only
    # accepts credentials below .local, so the config ships there.
    bundle = tar_bytes([
        (ROOT / "scripts/f3.2/trial.py", "scripts/f3.2/trial.py"),
        (ROOT / "sdk/python/messaging.py", "sdk/python/messaging.py"),
        (f3load, "f3load"),
        (config, ".local/config.json"),
        (run_dir, f"runs/{run_id}"),
    ])
    archive = private / "trial-bundle.tar.gz"
    archive.write_bytes(bundle)
    os.chmod(archive, 0o600)
    # fs/write creates the parent as root, so the guest user needs both a
    # directory it owns and ownership of what was uploaded into it.
    execute(api, state, "generator", f"""
set -eu
sudo -n mkdir -p {REMOTE}
sudo -n chown "$(id -u):$(id -g)" {REMOTE}
chmod 700 {REMOTE}
""")
    upload(api, state, "generator", archive, f"{REMOTE}/trial-bundle.tar.gz")
    take_ownership(api, state, "generator")

    start_telemetry(api, state, run_id, cell, rep)
    launch = execute(api, state, "generator", f"""
set -eu
rm -rf {REMOTE}/trial
mkdir -p {REMOTE}/trial
tar -xzf {REMOTE}/trial-bundle.tar.gz -C {REMOTE}/trial
chmod 600 {REMOTE}/trial/.local/config.json
cd {REMOTE}/trial
python3 -B scripts/f3.2/trial.py run --run-dir runs/{run_id} \
  --private-config .local/config.json --f3load ./f3load
""", timeout=280)
    collected = execute(api, state, "generator",
                        f"cd {REMOTE}/trial && tar -czf - runs/{run_id} | base64 -w0")
    payload = base64.b64decode(collected["stdout"].strip())
    with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as bundle_in:
        bundle_in.extractall(private, filter="data")
    telemetry = collect_telemetry(api, state, run_dir, run_id)
    subprocess.run([sys.executable, "-B", str(ROOT / "scripts/f3.2/trial.py"), "seal",
                    "--run-dir", str(run_dir)], check=True)
    return {"run_id": run_id, "run_kind": run_kind, "cell": cell, "rep": rep,
            "seed": seed, "plan": str(plan), "plan_sha256": hashlib.sha256(
                plan.read_bytes()).hexdigest(), "run_dir": str(run_dir),
            "telemetry": telemetry,
            "launch": launch["stdout"].strip().splitlines()[-3:]}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("deploy", "route", "status", "reset", "trial"):
        command = commands.add_parser(action)
        command.add_argument("--key-file", type=Path, required=True)
        command.add_argument("--journal", type=Path, required=True)
        if action == "trial":
            command.add_argument("--plan", type=Path)
            command.add_argument("--cell", choices=("C", "D"), default="C")
            command.add_argument("--rep", type=int, default=0)
            command.add_argument("--seed", type=int, default=101)
            command.add_argument("--run-kind", choices=TRIAL_KINDS,
                                 default="functional")
    args = parser.parse_args()
    os.umask(0o077)
    journal = args.journal.resolve()
    if journal.is_dir():
        journal = journal / "private/journal.json"
    state = freestyle.load(journal)
    api = freestyle.Freestyle(args.key_file)
    private = journal.parent

    if args.action == "deploy":
        result = deploy(api, state, private)
    elif args.action == "route":
        result = publish_route(api, state, journal)
    elif args.action == "reset":
        result = reset(api, state, private)
    elif args.action == "trial":
        result = trial(api, state, private, journal, args.plan, args.cell,
                       args.rep, args.seed, args.run_kind)
    else:
        result = status(api, state)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
