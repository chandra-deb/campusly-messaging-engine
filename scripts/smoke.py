"""Local API smoke. A unique group is kept for each run. Synthetic keys only."""
import os
from pathlib import Path
import subprocess
import sys
from time import monotonic, sleep
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk/python"))
from messaging import Client


def host_port():
    if "MESSAGING_PORT" in os.environ:
        return os.environ["MESSAGING_PORT"]
    try:
        mapping = subprocess.check_output(
            ["docker", "compose", "--env-file", ".local/dev.env", "port", "api", "8090"],
            cwd=ROOT, text=True, stderr=subprocess.DEVNULL, timeout=3,
        ).strip()
        host, _, port = mapping.rpartition(":")
        if (host and port.isascii() and port.isdigit()
                and len(port) <= 5 and 0 < int(port) <= 65535):
            return port
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return "18094"


BASE = "http://127.0.0.1:" + host_port()


def worker_host_port():
    if "MESSAGING_WORKER_PORT" in os.environ:
        return os.environ["MESSAGING_WORKER_PORT"]
    try:
        mapping = subprocess.check_output(
            ["docker", "compose", "--env-file", ".local/dev.env", "port", "worker", "8091"],
            cwd=ROOT, text=True, stderr=subprocess.DEVNULL, timeout=3,
        ).strip()
        host, _, port = mapping.rpartition(":")
        if (host and port.isascii() and port.isdigit()
                and len(port) <= 5 and 0 < int(port) <= 65535):
            return port
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return "18095"


WORKER_BASE = "http://127.0.0.1:" + worker_host_port()


def token(kind, subject, scope):
    return subprocess.check_output([ROOT / ".local/devissuer", "token", ROOT / ".local/issuer",
                                    kind, subject, scope], text=True).strip()


def client(kind, subject, scopes):
    credential = token(kind, subject, scopes)
    return Client(BASE, lambda: credential)


def ready(base=BASE):
    deadline = monotonic() + 25
    while monotonic() < deadline:
        try:
            with urlopen(base + "/readyz", timeout=2) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        sleep(.25)
    raise RuntimeError("messaging API did not become ready")


def metric(body, name):
    prefix = name + " "
    for line in body.splitlines():
        if line.startswith(prefix):
            try:
                return float(line[len(prefix):].split()[0])
            except (IndexError, ValueError):
                return None
    return None


def wait_for_outbox():
    deadline = monotonic() + 10
    while monotonic() < deadline:
        try:
            with urlopen(WORKER_BASE + "/metrics", timeout=2) as response:
                body = response.read().decode("utf-8")
        except OSError:
            pass
        else:
            published = metric(body, "messaging_outbox_published_total")
            backlog = metric(body, "messaging_outbox_backlog")
            if published is not None and published >= 1 and backlog == 0:
                return
        sleep(.25)
    raise RuntimeError("outbox worker did not publish the smoke event")


if __name__ == "__main__":
    ready()
    service = client("service", "adapter", "provision")
    room = service.provision("group", [{"kind": "agent", "sub": "echo"}, {"kind": "human", "sub": "reader"}])
    agent = client("agent", "echo", "send")
    reader = client("human", "reader", "history")
    sent = agent.send(room, "smoke-1", "Synthetic hello")
    assert sent["sender"] == "agent:echo" and sent["seq"] == 1
    assert reader.history(room) == [sent]
    print("PASS agent send and human history")
    ready(WORKER_BASE)
    wait_for_outbox()
    print("PASS outbox worker publish")
