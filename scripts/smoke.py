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

BASE = "http://127.0.0.1:" + os.environ.get("MESSAGING_PORT", "18094")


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
