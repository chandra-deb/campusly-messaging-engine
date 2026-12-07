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
    cluster.py gate5   --key-file KEY --journal DIR
    cluster.py trial   --key-file KEY --journal DIR \
                       [--plan PLAN] [--cell C|D] [--rep N] [--seed N] \
                       [--run-kind functional|pilot|accepted_candidate]
"""

from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import http.client
import io
import json
import os
import secrets
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import freestyle  # noqa: E402
from trial import KINDS as TRIAL_KINDS, RUN_ID as TRIAL_RUN_ID  # noqa: E402
from trial import validate_plan as validate_trial_plan  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
CLUSTER_DIR = Path("deployments/cluster")
REMOTE = "/tmp/f32"
PROXY_PORT = 18080
SECRET_KEYS = (
    "DB_ADMIN_PASSWORD",
    "TELEMETRY_PG_PASSWORD",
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
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as out:
        temp = Path(out.name)
        try:
            # A POSIX default ACL can widen the requested creation mode.
            os.fchmod(out.fileno(), 0o600)
            out.write(content)
            out.flush()
            os.fsync(out.fileno())
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


def parse_env(path: Path) -> dict[str, str]:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.partition("=")
            values[name] = value
    return values


def ensure_secrets(private: Path) -> dict[str, str]:
    path = private / "cluster.env"
    values = parse_env(path) if path.exists() else {}
    missing = [name for name in SECRET_KEYS if not values.get(name)]
    if missing:
        values.update({name: secrets.token_hex(24) for name in missing})
        write_private(path, "".join(f"{name}={values[name]}\n" for name in SECRET_KEYS))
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
                     "TELEMETRY_PG_PASSWORD": values["TELEMETRY_PG_PASSWORD"],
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
    files["postgres"]["init_telemetry"] = ROOT / CLUSTER_DIR / "init-telemetry.sh"
    for role in ("api", "edge"):
        files[role]["public"] = ROOT / ".local/issuer/public.json"

    # Role-local telemetry credentials: the monitor user is read-only, and
    # the collector never writes a credential into its output.
    for role in ("api", "edge"):
        (private / f"telemetry-{role}.env").unlink(missing_ok=True)
    pg_dsn = (f"postgresql://f32_telemetry:{values['TELEMETRY_PG_PASSWORD']}@127.0.0.1:5432"
              "/messaging?sslmode=disable&connect_timeout=5")
    redis_url = f"redis://monitor:{values['REDIS_MONITOR_PASSWORD']}@127.0.0.1:6379/0"
    telemetry = {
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
            timeout: int = 280, retries: int | None = None) -> dict:
    vm = state["vms"][role]["id"]
    result = api.call("POST", f"/v5/vms/{vm}/exec-await", {
        "command": "bash -s",
        "stdin": base64.b64encode(script.encode()).decode(),
        "timeoutMs": timeout * 1000,
    }, timeout=timeout + 5, retries=retries)
    if result.get("statusCode") != 0:
        # Guest stderr may contain DSNs or interpolated Compose values.
        fail(f"{role} command failed (exit {result.get('statusCode')})")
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
    return (f"cd {shlex.quote(REMOTE + '/cluster')} && docker compose --env-file {role}.env "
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
if docker exec "$cid" sh -ec '
    PGPASSWORD="$MESSAGING_PASSWORD" psql -h 127.0.0.1 -U messaging -d messaging -Atqc "select 1" >/dev/null
    PGPASSWORD="$TELEMETRY_PG_PASSWORD" psql -h 127.0.0.1 -U f32_telemetry -d messaging -Atqc "select count(*) from pg_stat_statements" >/dev/null
' 2>/dev/null; then echo 1; else echo initializing; fi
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

    telemetry_bundle = telemetry_archive(private)
    base_images = {"postgres": ("postgres:15-alpine@sha256:5fe8ca7fc662071188c30271cb870d1ce9a6ec4578c934b064697ae77a9241e1",),
                   "redis": ("redis:alpine@sha256:2afba59292f25f5d1af200496db41bea2c6c816b059f57ae74703a50a03a27d0",),
                   "api": (),
                   "edge": ()}
    for role, uploads in files.items():
        execute(api, state, role,
                f"set -eu; mkdir -p {REMOTE}/cluster {REMOTE}/deployments; chmod 700 {REMOTE}")
        if role in ("api", "edge"):
            execute(api, state, role, f"sudo -n rm -f {REMOTE}/cluster/telemetry-{role}.env")
        for name, source in uploads.items():
            # Container-read artifacts must stay readable by the uid inside
            # the container; secrets and the image stay owner-only.
            if name == "init":
                destination, mode = f"{REMOTE}/init-db.sh", 0o644
            elif name == "init_telemetry":
                destination, mode = f"{REMOTE}/cluster/init-telemetry.sh", 0o755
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
        upload(api, state, role, telemetry_bundle, f"{REMOTE}/telemetry.tar.gz")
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
        report["guests"][role] = {"files": sorted(uploads),
                                 "image": image_id if role in ("api", "edge") else None}

    # The generator runs no Compose project, but it does run the collector.
    execute(api, state, "generator",
            f"set -eu; mkdir -p {REMOTE}/telemetry-tool; chmod 700 {REMOTE}")
    upload(api, state, "generator", telemetry_bundle,
           f"{REMOTE}/telemetry.tar.gz")
    take_ownership(api, state, "generator")
    execute(api, state, "generator",
            f"set -eu; tar -xzf {REMOTE}/telemetry.tar.gz -C {REMOTE}/telemetry-tool")

    execute(api, state, "postgres", "command -v psql >/dev/null 2>&1 || "
            "(sudo -n env DEBIAN_FRONTEND=noninteractive apt-get update -qq && "
            "sudo -n env DEBIAN_FRONTEND=noninteractive "
            "apt-get install -y -qq --no-install-recommends postgresql-client)")
    execute(api, state, "postgres", f"set -eu\n{compose('postgres', 'up -d --remove-orphans')}")
    report["postgres"] = wait_service(api, state, "postgres", "db")
    wait_database(api, state)

    execute(api, state, "redis", f"set -eu\n{compose('redis', 'up -d --remove-orphans')}")
    report["redis"] = wait_service(api, state, "redis", "redis")
    report["telemetry_preflight"] = {role: telemetry_preflight(api, state, role)
                                     for role in ("postgres", "redis")}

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
        fail(f"migration did not succeed: {migrated}")
    report["migrate"] = migrated
    report["api"] = wait_service(api, state, "api", "api", healthy=False)
    report["worker"] = wait_service(api, state, "api", "worker", healthy=False)
    report["ingress"] = wait_service(api, state, "api", "ingress", healthy=False)
    execute(api, state, "edge", f"set -eu\n{compose('edge', 'up -d --remove-orphans')}")
    report["edge"] = wait_service(api, state, "edge", "edge", healthy=False)

    report.update(wait_endpoints(api, state))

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
    with private_binary(archive) as out:
        out.write(tar_bytes([(p, p.name) for p in sorted(source.glob("*.py"))]))
    return archive


def private_binary(path):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    os.fchmod(fd, 0o600)
    return os.fdopen(fd, "wb")


def telemetry_preflight(api, state, role):
    source = "pg" if role == "postgres" else "redis"
    disable = "--no-redis" if role == "postgres" else "--no-pg"
    script = f"""
set -eu
umask 077
tmp=$(mktemp -d {REMOTE}/preflight.XXXXXXXX)
trap 'rm -rf "$tmp"' EXIT
python3 -B {REMOTE}/telemetry-tool/collector.py --quiet --role {role} \\
  --clock-domain preflight/{role} --out "$tmp/sample" --stop-file "$tmp/stop" \\
  --interval 10 --duration 20 --no-cgroup {disable} \\
  --service-env {REMOTE}/cluster/telemetry-{role}.env &
pid=$!
while kill -0 "$pid" 2>/dev/null && ! grep -Eq '"type" *: *"sample"' "$tmp/sample" 2>/dev/null; do sleep .1; done
touch "$tmp/stop"
wait "$pid"
python3 - "$tmp/sample" <<'PY'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1])]
start = rows[0]
sources = start["config"]["sources"]
samples = [row for row in rows if row["type"] == "sample"]
active_errors = start["startup_errors"]
errors = [e for row in samples for e in row["errors"] if e["source"] == "{source}"]
print(json.dumps(dict(source=sources["{source}"], samples=len(samples),
                      startup_errors=len(active_errors), sample_errors=len(errors))))
PY
"""
    result = json.loads(execute(api, state, role, script, timeout=40)["stdout"])
    if (not result["source"]["enabled"] or result["samples"] < 1
            or result["startup_errors"] or result["sample_errors"]
            or (role == "postgres" and not result["source"]["statements"])):
        fail(f"{role} telemetry preflight failed: {result}")
    return result


def measure_clock_uncertainty(api, state):
    """Bound each guest clock with the fastest of several cheap probes.

    ``date`` avoids a multi-second cold Python/TLS outlier, and the
    minimum-RTT sample is the tightest bracket the controller observed.
    """
    clocks = {}
    for role in TELEMETRY_ROLES:
        samples = []
        for _ in range(4):
            t0 = time.time_ns()
            response = execute(api, state, role, "date +%s%N", timeout=15)
            t1 = time.time_ns()
            guest = int(response["stdout"].strip())
            rtt = t1 - t0
            if rtt < 0:
                fail("controller wall clock stepped during clock measurement")
            skew = abs(guest - (t0 + t1) // 2)
            samples.append(dict(t0_ns=t0, t1_ns=t1, guest_ns=guest, rtt_ns=rtt,
                                skew_ns=skew, sync_uncertainty_ns=skew + rtt // 2))
        clocks[role] = min(samples, key=lambda sample: sample["rtt_ns"])
    return clocks


def stop_telemetry_all(api, state):
    script = rf"""
set -eu
pattern='telemetry-tool/(collector|probe)\.py'
for d in {REMOTE}/telemetry {REMOTE}/telemetry/*/; do
  [ ! -d "$d" ] || touch "$d/stop"
done
gone() {{ ! pgrep -f "$pattern" >/dev/null; }}
# Collectors flush sample_stop/probe_stop on their own; postgres polls psql
# for up to 5s and the internal probe cycle is 6s, so wait past both.
for i in $(seq 1 20); do gone && exit 0; sleep .5; done
pkill -TERM -f "$pattern" || true
for i in $(seq 1 8); do gone && exit 0; sleep .5; done
pkill -KILL -f "$pattern" || true
for i in 1 2 3 4 5; do gone && exit 0; sleep .2; done
! pgrep -f "$pattern" >/dev/null
"""
    # Each role must be attempted even if one host is unreachable.
    with ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(lambda role: execute(api, state, role, script, timeout=30), TELEMETRY_ROLES))


def start_telemetry(api, state, private, manifest, clocks, duration):
    run_id, cell, rep = (manifest[key] for key in ("run_id", "cell", "rep"))
    directory = f"{REMOTE}/telemetry/{run_id}"
    rooms = private / f"rooms-{run_id}.txt"
    write_private(rooms, "".join(f"messaging:v1:app:{APP_ID}:conv:{r['room_id']}\n"
                                 for r in manifest["rooms"]))
    services = {"api": ("api", "worker", "ingress"), "edge": ("edge",),
                "postgres": ("db",), "redis": ("redis",), "generator": ()}
    options = {
        "api": ["--no-pg", "--no-redis", "--ops", "api=http://127.0.0.1:8090/metrics",
                "--ops", "worker=http://127.0.0.1:8091/metrics", "--ops", "proxy=http://127.0.0.1:8094/metrics"],
        "edge": ["--no-pg", "--no-redis", "--ops", "edge=http://127.0.0.1:8093/metrics"],
        "postgres": ["--no-redis", "--diskstats", "--service-env", f"{REMOTE}/cluster/telemetry-postgres.env"],
        "redis": ["--no-pg", "--rooms-file", f"{directory}/rooms.txt",
                  "--service-env", f"{REMOTE}/cluster/telemetry-redis.env"],
        "generator": ["--no-pg", "--no-redis", "--no-cgroup"],
    }

    def launch(role):
        execute(api, state, role,
                f"set -eu; umask 077; mkdir -p {shlex.quote(REMOTE + '/telemetry')}; "
                f"mkdir {shlex.quote(directory)}")
        if role == "redis":
            upload(api, state, role, rooms, f"{directory}/rooms.txt")
            execute(api, state, role,
                    f'sudo -n chown "$(id -u):$(id -g)" {shlex.quote(directory + "/rooms.txt")}')
        args = options[role]
        for service in services[role]:
            inspect = "docker inspect -f '{{.State.Pid}}' \"$(" + compose(role, f"ps -q {service}") + ")\""
            pid = int(execute(api, state, role, inspect)["stdout"].strip())
            if pid < 1:
                fail(f"{role}/{service} is stopped")
            alias = "postgres" if service == "db" else service
            args.extend(["--cgroup-target", f"{alias}=pid:{pid}"])
        host = f"{state['prefix']}-{role}"
        common = ["--run-id", run_id, "--cell", cell, "--rep", str(rep), "--role", role,
                  "--host-alias", host, "--clock-domain", f"{run_id}/{role}/{host}/monotonic",
                  "--sync-uncertainty-ns", str(clocks[role]["sync_uncertainty_ns"]),
                  "--stop-file", f"{directory}/stop"]
        commands = [("collector", role, ["--interval", "1", "--duration", str(duration), *args])]
        if role == "generator":
            # Root is rejected by the ingress proxy's path filter. A declared
            # 404 still proves DNS, TCP, TLS and HTTP TTFB end to end while
            # adding no request to api or the proxy's measured route.
            target = f"ingress=https://{state['tls']['domain']}/"
            commands.append(("probe", "probe-generator",
                             ["--target", target, "--allow-status", "404"]))
        if role == "api":
            targets = []
            for peer, port in (("postgres", 5432), ("redis", 6379), ("edge", 8092)):
                targets.extend(["--target", f"{peer}=tcp://{state['guest_specs'][peer]['private_ipv4']}:{port}"])
            commands.append(("probe", "probe-internal", targets))
        script = "set -eu\numask 077\n"
        for tool, name, flags in commands:
            if tool == "probe":
                flags += ["--interval", "2.0", "--count", str(duration // 2 + 1)]
            cmd = ["python3", "-B", f"{REMOTE}/telemetry-tool/{tool}.py", *common,
                   "--out", f"{directory}/{name}.jsonl", *flags]
            log = shlex.quote(f"{directory}/{name}.log")
            script += f"setsid {shlex.join(cmd)} < /dev/null >{log} 2>&1 &\n"
        # Verify each collector actually wrote its first complete sample.
        sample = shlex.quote(f"{directory}/{role}.jsonl")
        script += f"""for i in $(seq 1 100); do
  grep -Eq '"type" *: *"sample"' {sample} 2>/dev/null && exit 0
  sleep .2
done
exit 1
"""
        execute(api, state, role, script, timeout=30)

    with ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(launch, TELEMETRY_ROLES))
    time.sleep(1.5)


def fetch_file(api, state, role, remote_path):
    """Fetch an immutable file in bounded, replayable reads. Verify the entire digest."""
    path = shlex.quote(remote_path)
    metadata = execute(api, state, role, f"set -eu; stat -c %s {path}; sha256sum {path}",
                       retries=3)["stdout"].split()
    size, digest = int(metadata[0]), metadata[1]
    # 256 KiB blocks turn a 3 MiB archive into a dozen calls instead of a
    # hundred, which keeps the control-plane exposure short.
    chunk = 262144
    data = bytearray()
    for index in range((size + chunk - 1) // chunk):
        expected = min(chunk, size - len(data))
        command = (f"set -o pipefail; dd if={path} bs={chunk} skip={index} count=1 "
                   f"status=none | base64 -w0")
        block = b""
        for attempt in range(5):
            block = b""
            try:
                raw = execute(api, state, role, command, timeout=30, retries=3)["stdout"].strip()
                block = base64.b64decode(raw, validate=True)
            except (ValueError, freestyle.APIError, OSError, http.client.HTTPException):
                pass
            if len(block) == expected:
                break
            if attempt == 4:
                fail(f"incomplete {role} evidence transfer at block {index}")
            time.sleep(1 + attempt)
        data.extend(block)
    if hashlib.sha256(data).hexdigest() != digest:
        fail(f"{role} evidence SHA-256 mismatch")
    return data


def collect_streams(api, state, run_dir, run_id, streams, folder):
    destination = run_dir / folder
    destination.mkdir(mode=0o700, exist_ok=True)

    def collect(stream_spec):
        role, remote_name, local_name = stream_spec
        raw_path = f"{REMOTE}/telemetry/{run_id}/{remote_name}.jsonl"
        path = shlex.quote(raw_path)
        execute(api, state, role, f"set -eu; umask 077; gzip -c {path} > {path}.gz")
        target = destination / f"{local_name}.jsonl"
        compressed = fetch_file(api, state, role, raw_path + ".gz")
        with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as gzip_file, private_binary(target) as out:
            shutil.copyfileobj(gzip_file, out)
        records = matching = 0
        last_type = None
        with target.open("rb") as handle:
            for line in handle:
                row = json.loads(line)
                records += 1
                matching += row.get("run_id") == run_id and row.get("role") == role
                last_type = row.get("type")
        stop = "sample_stop" if folder == "telemetry" else "probe_stop"
        if not records or matching != records or last_type != stop:
            fail(f"incomplete or foreign {local_name} {folder} stream")
        return local_name, {"records": records, "run_records": matching, "bytes": target.stat().st_size}

    with ThreadPoolExecutor(max_workers=len(streams)) as pool:
        return dict(pool.map(collect, streams))


def collect_telemetry(api, state, run_dir, run_id):
    return collect_streams(api, state, run_dir, run_id,
                           [(r, r, r) for r in TELEMETRY_ROLES], "telemetry")


def collect_probes(api, state, run_dir, run_id):
    return collect_streams(api, state, run_dir, run_id,
                           [("generator", "probe-generator", "generator"),
                            ("api", "probe-internal", "internal")], "probes")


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


def wait_endpoints(api, state):
    return {f"{name}_ready": probe_ready(api, state, role, f"http://127.0.0.1:{port}/readyz")
            for name, role, port in (("api", "api", 8090), ("worker", "api", 8091),
                                     ("proxy", "api", 8094), ("edge", "edge", 8093))}


def reset(api: freestyle.Freestyle, state: dict, private: Path) -> dict:
    """Return the disposable lab to one measured starting state.

    The PostgreSQL volume is recreated, so ``init-db.sh`` runs again and
    every role credential is applied to an empty database. The one-shot
    migration is then applied before any long-lived consumer starts. Redis
    carries no persistence, so it needs no equivalent step, but api, worker
    and edge are recreated so no pool connection survives the reset.
    """
    report = {}

    stop_telemetry_all(api, state)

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
    report.update(wait_endpoints(api, state))
    return report


RUN_KIND_ALIASES = {"functional": "fn", "pilot": "pilot", "accepted_candidate": "ac"}


def new_run_id(private: Path, kind: str, cell: str, rep: int, seed: int) -> str:
    """Build a collision-free run ID that fits telemetry's 64-char alias."""
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    base = f"f3.2-cluster-{RUN_KIND_ALIASES[kind]}-{cell}-r{rep}-s{seed}-{stamp}"
    run_id = base
    suffix = 2
    while (private / "runs" / run_id).exists():
        run_id = f"{base}-{suffix}"
        suffix += 1
    if len(run_id) > 64 or not TRIAL_RUN_ID.fullmatch(run_id):
        fail(f"run ID does not fit the 64-character evidence alias: {run_id}")
    return run_id


def trial(api: freestyle.Freestyle, state: dict, private: Path, journal: Path,
          plan_path: Path | None, cell: str, rep: int, seed: int,
          run_kind: str, approved_plan_sha256=None, no_telemetry=False) -> dict:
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
    prepare_cmd = [
        sys.executable, "-B", str(ROOT / "scripts/f3.2/trial.py"), "prepare",
        "--plan", str(plan), "--run-id", run_id, "--cell", cell, "--rep", str(rep),
        "--seed", str(seed), "--run-dir", str(run_dir), "--private-config", str(config),
        "--issuer-dir", str(ROOT / ".local/issuer"), "--devissuer", str(ROOT / ".local/devissuer"),
        "--api", f"https://{domain}", "--websocket", f"wss://{domain}/v1/ws",
    ]
    if approved_plan_sha256:
        prepare_cmd.extend(["--approved-plan-sha256", approved_plan_sha256])
    duration = sum(document["workload"][key] for key in ("warmup_seconds", "measure_seconds", "drain_seconds"))
    remote = f"{REMOTE}/trials/{run_id}"
    remote_config = f"{REMOTE}/private-configs/{run_id}.json"
    provisioned = observing = launched = config_upload_attempted = False
    rc = None
    report = {"run_id": run_id, "run_kind": run_kind, "cell": cell, "rep": rep,
              "seed": seed, "plan_sha256": hashlib.sha256(plan.read_bytes()).hexdigest(),
              "telemetry_enabled": not no_telemetry}
    recovery_errors = {}

    def recover(label, operation):
        try:
            report[label] = operation()
        except SystemExit as exc:
            recovery_errors[label] = str(exc)
        except Exception as exc:
            recovery_errors[label] = type(exc).__name__

    try:
        stop_telemetry_all(api, state)
        subprocess.run(prepare_cmd, check=True, env={**os.environ, "no_proxy": domain, "NO_PROXY": domain})
        archive = private / f"bundle-{run_id}.tar.gz"
        with private_binary(archive) as out:
            out.write(tar_bytes([
                (ROOT / "scripts/f3.2/trial.py", "scripts/f3.2/trial.py"),
                (ROOT / "sdk/python/messaging.py", "sdk/python/messaging.py"),
                (ROOT / ".local/f3load", "f3load"),
                (run_dir, f"runs/{run_id}"),
            ]))
        execute(api, state, "generator",
                f"set -eu; umask 077; mkdir -p {REMOTE}/trials {REMOTE}/private-configs; "
                f"mkdir {shlex.quote(remote)}")
        config_upload_attempted = True
        upload(api, state, "generator", config, remote_config)
        upload(api, state, "generator", archive, f"{remote}/bundle.tar.gz")
        execute(api, state, "generator", f"""set -eu
cd {shlex.quote(remote)}
umask 077
sudo -n chown "$(id -u):$(id -g)" bundle.tar.gz {shlex.quote(remote_config)}
tar -xzf bundle.tar.gz
chmod 600 {shlex.quote(remote_config)}
""")
        provisioned = True
        if not no_telemetry:
            clocks = measure_clock_uncertainty(api, state)
            report["clock_measurements"] = clocks
            observing = True
            start_telemetry(api, state, private, json.loads((run_dir / "manifest.json").read_bytes()),
                            clocks, duration + 180)
        launched = True
        execute(api, state, "generator", f"""set -eu
cd {shlex.quote(remote)}
umask 077
setsid bash -c 'python3 -B scripts/f3.2/trial.py run --run-dir runs/{run_id} --private-config {remote_config} --f3load ./f3load
rc=$?
printf "%s\\n" "$rc" > exit.tmp && mv exit.tmp exit.code' >/dev/null 2>&1 </dev/null &
echo $! > trial.pid
""", timeout=15)
        # The exit file can appear between kill -0 and the else branch, so
        # re-check it before declaring the detached trial lost.
        poll = f"""set -eu
cd {shlex.quote(remote)}
if [ -f exit.code ]; then cat exit.code
elif kill -0 "$(cat trial.pid)" 2>/dev/null; then echo running
elif [ -f exit.code ]; then cat exit.code
else echo lost; fi
"""
        deadline = time.monotonic() + duration + 180
        poll_failures = 0
        while time.monotonic() < deadline:
            try:
                status = execute(api, state, "generator", poll, timeout=15, retries=3)["stdout"].strip()
            except (freestyle.APIError, OSError, http.client.HTTPException) as exc:
                # A control-plane hiccup must never SIGKILL a healthy trial.
                if isinstance(exc, freestyle.APIError) and exc.status not in freestyle.TRANSIENT_STATUSES:
                    raise
                poll_failures += 1
                if poll_failures > 6:
                    fail(f"generator poll failed {poll_failures} times for {run_id}")
                time.sleep(4)
                continue
            poll_failures = 0
            if status.isdigit():
                rc = int(status)
                break
            if status != "running":
                fail(f"generator trial process lost for {run_id}")
            time.sleep(4)
        if rc is None:
            fail(f"generator trial exceeded deadline for {run_id}")
        time.sleep(2)
    finally:
        if launched and rc is None:
            recover("stop_generator", lambda: terminate_trial(api, state, remote))
        recover("stop_observers", lambda: stop_telemetry_all(api, state))
        if config_upload_attempted:
            recover("remove_guest_credentials", lambda: execute(
                api, state, "generator", f"sudo -n rm -f {shlex.quote(remote_config)}")["statusCode"])
        if provisioned:
            recover("generator_evidence", lambda: recover_run(api, state, remote, run_dir))
        if observing:
            recover("telemetry", lambda: collect_telemetry(api, state, run_dir, run_id))
            recover("probes", lambda: collect_probes(api, state, run_dir, run_id))
        report["trial_exit"] = rc
        report["recovery_errors"] = recovery_errors
        if (run_dir / "manifest.json").is_file():
            write_private(run_dir / "run/controller.json", json.dumps(report, indent=2) + "\n")
            subprocess.run([sys.executable, "-B", str(ROOT / "scripts/f3.2/trial.py"), "seal",
                            "--run-dir", str(run_dir)], check=True)
    if rc or recovery_errors:
        fail(f"trial exit={rc}, recovery errors={recovery_errors}; sealed evidence: {run_dir}")
    return {**report, "run_dir": str(run_dir)}


def terminate_trial(api, state, remote):
    execute(api, state, "generator", f"""set -u
cd {shlex.quote(remote)}
# A written exit.code means the detached runner is already done: never
# signal it, and give the writer a moment to leave before evidence is tarred.
if [ -f exit.code ]; then exit 0; fi
if [ ! -s trial.pid ]; then exit 0; fi
pid=$(cat trial.pid)
kill -TERM -- "-$pid" 2>/dev/null || true
for i in 1 2 3 4 5 6; do
  kill -0 -- "-$pid" 2>/dev/null || exit 0
  sleep .5
done
kill -KILL -- "-$pid" 2>/dev/null || true
""", timeout=30)


def recover_run(api, state, remote, run_dir):
    run_id = run_dir.name
    execute(api, state, "generator",
            f"set -eu; cd {shlex.quote(remote)}; umask 077; "
            f"tar -czf evidence.tar.gz -C {shlex.quote('runs/' + run_id)} .")
    data = fetch_file(api, state, "generator", f"{remote}/evidence.tar.gz")
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        for member in archive:
            path = Path(member.name)
            if path.is_absolute() or ".." in path.parts or not (member.isdir() or member.isfile()):
                fail("unexpected generator archive member")
            if not path.parts or member.isdir():
                continue
            if path.parts[0] not in {"run", "raw", "logs"}:
                if str(path) in {"manifest.json", "plan.json"}:
                    if archive.extractfile(member).read() != (run_dir / path).read_bytes():
                        fail("generator manifest or plan changed")
                    continue
                fail("unexpected file in generator evidence")
            target = run_dir / path
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with private_binary(target) as out:
                shutil.copyfileobj(archive.extractfile(member), out)
    return {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def stream_sources(path):
    """Read the first record of a telemetry stream and return its sources."""
    with Path(path).open("rb") as handle:
        for line in handle:
            if line.strip():
                return ((json.loads(line).get("config") or {}).get("sources") or {})
    return {}


def analyze_functional(run_dir, out, offers, readers, deliveries, pg_expected=True):
    analysis = ROOT / "docs/experiments/f3.2/analysis"
    cmd = ["--run-dir", str(run_dir), "--out", str(out)]
    subprocess.run([sys.executable, "-B", str(analysis / "analyze.py"), *cmd, "--quiet"], check=True)
    summary = json.loads((out / "summary.json").read_bytes())
    if (summary["qualification_status"] != "not_eligible"
            or any(check["violations"] for check in summary["checks"].values())
            or any(n for k, n in summary["counts"].items() if "mismatch" in k)):
        fail(f"functional analysis failed in {out}")
    subprocess.run([sys.executable, "-B", str(analysis / "analyze_telemetry.py"),
                    *cmd, "--strict-redis-cap"], check=True)
    gate = json.loads((out / "gate5_reconciliation.json").read_bytes())
    checks = gate["checks"]
    expected = {"writes_to_outbox": offers, "active_subscriptions": readers,
                "publish_subscriber_sum": deliveries, "broker_frames_received": deliveries,
                "ws_hints_written": deliveries, "recipient_bodies_applied": deliveries}
    observed = {k: checks[k]["observed"] for k in expected}
    telemetry = json.loads((out / "telemetry_checks.json").read_bytes())["checks"]
    health = telemetry["collector_health"]["detail"]["roles"]
    statuses = {name: telemetry[name]["status"]
                for name in ("files_present", "run_id_integrity", "redis_cap")}
    # An ops scrape, broker read or database read that errored once leaves a
    # hole in the measured window even when the reconciliation still sums.
    forbidden = sorted(
        f"{role}:{source}"
        for role in ("api", "edge", "postgres", "redis")
        for source, count in (health.get(role, {}).get("sample_error_counts") or {}).items()
        if count and (source.startswith("ops:") or source == "redis"
                      or (source == "pg" and pg_expected))
    )
    if any(status != "pass" for status in statuses.values()) or forbidden:
        fail(f"Gate 5 telemetry failed: checks={statuses}, source_errors={forbidden}")
    if pg_expected:
        pg = (stream_sources(run_dir / "telemetry" / "postgres.jsonl").get("pg") or {})
        if not (pg.get("enabled") and pg.get("statements")):
            fail(f"Gate 5 postgres telemetry incomplete: {pg}")
    if gate["status"] != "pass" or observed != expected:
        fail(f"Gate 5 failed: {observed}, reconciliation={gate['status']}, "
             f"telemetry={statuses}, source_errors={forbidden}")
    if gate["cell"] == "D":
        rows = [json.loads(line) for line in (run_dir / "raw/canonical.jsonl").read_bytes().splitlines()]
        if len({r["room_id"] for r in rows if r["seq"] == 1}) != 8:
            fail(f"Gate 5 did not observe colliding first sequences across eight rooms: {out}")
    return {"status": gate["status"], "writes": gate["denominators"]["send_done_sent"], **observed}


def gate5_plan(cell):
    readers, rate, seconds = (3, 1, 2) if cell == "C" else (8, 2, 8)
    return {
        "schema_version": 1, "architecture": "A2", "run_kind": "functional", "readers": readers,
        # These plans only reconcile known counts. Retain the ordinary p99
        # reporting threshold, while excluding power from functional eligibility.
        "analysis": {"percentile_method": "nearest-rank", "p99_min_completions": 20,
                     "criteria": {"require_power": False}},
        "workload": {"arrival": "fixed", "offered_rate_per_second": rate, "warmup_seconds": 0,
                     "measure_seconds": seconds, "drain_seconds": 4, "payload_sizes": [128],
                     "payload_mix": [1], "max_in_flight": 4, "history_page_limit": 100,
                     "fetch_retry_millis": 5, "fetch_timeout_millis": 2000},
    }


def gate5(api, state, private, journal):
    result = {"reset": reset(api, state, private)}
    for cell, readers, offers, deliveries in (("C", 3, 2, 6), ("D", 8, 16, 16)):
        plan = private / f"plan-gate5-{cell}.json"
        write_private(plan, json.dumps(gate5_plan(cell)))
        completed = trial(api, state, private, journal, plan, cell, 0, 101, "functional")
        run_dir = Path(completed["run_dir"])
        out = private / "analysis" / run_dir.name
        verdict = analyze_functional(run_dir, out, offers, readers, deliveries)
        result[cell] = {"run_dir": str(run_dir), "analysis": str(out), **verdict}
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("deploy", "route", "status", "reset", "trial", "gate5"):
        command = commands.add_parser(action)
        command.add_argument("--key-file", type=Path, required=True)
        command.add_argument("--journal", type=Path, required=True)
        if action == "trial":
            command.add_argument("--approved-plan-sha256")
            command.add_argument("--no-telemetry", action="store_true")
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
                       args.rep, args.seed, args.run_kind, args.approved_plan_sha256, args.no_telemetry)
    elif args.action == "gate5":
        result = gate5(api, state, private, journal)
    else:
        result = status(api, state)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
