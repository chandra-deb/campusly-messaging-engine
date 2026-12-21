"""Local API smoke. A unique group is kept for each run. Synthetic keys only."""
import os
from pathlib import Path
import subprocess
import sys
from time import monotonic, sleep
from urllib.request import urlopen
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk/python"))
from messaging import Client, RoomSyncer


def _valid_port(port):
    return (port.isascii() and port.isdigit()
            and len(port) <= 5 and 0 < int(port) <= 65535)


def _service_port(env_name, service, container_port, fallback):
    raw = os.environ.get(env_name, "").strip()
    if _valid_port(raw):
        return raw
    try:
        cmd = ["docker", "compose", "--env-file", ".local/dev.env"]
        project = os.environ.get("COMPOSE_PROJECT_NAME", "").strip()
        if project:
            cmd.extend(["-p", project])
        cmd.extend(["port", service, str(container_port)])
        mapping = subprocess.check_output(
            cmd, cwd=ROOT, text=True, stderr=subprocess.DEVNULL, timeout=3,
        ).strip()
        host, _, port = mapping.rpartition(":")
        if host and _valid_port(port):
            return port
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return fallback


def host_port():
    return _service_port("MESSAGING_PORT", "api", 8090, "18094")


BASE = "http://127.0.0.1:" + host_port()


def worker_host_port():
    return _service_port("MESSAGING_WORKER_PORT", "worker", 8091, "18095")


WORKER_BASE = "http://127.0.0.1:" + worker_host_port()


def edge_ws_host_port():
    return _service_port("MESSAGING_EDGE_WS_PORT", "edge", 8092, "18096")


def edge_ops_host_port():
    return _service_port("MESSAGING_EDGE_OPS_PORT", "edge", 8093, "18097")


EDGE_OPS_BASE = "http://127.0.0.1:" + edge_ops_host_port()
EDGE_WS_URL = "ws://127.0.0.1:" + edge_ws_host_port() + "/v1/ws"


def token(kind, subject, scope):
    return subprocess.check_output([ROOT / ".local/devissuer", "token", ROOT / ".local/issuer",
                                    kind, subject, scope], text=True).strip()


def client(kind, subject, scopes):
    credential = token(kind, subject, scopes)
    return Client(BASE, lambda: credential)


def ready(base=BASE, label="messaging API"):
    deadline = monotonic() + 25
    while monotonic() < deadline:
        try:
            with urlopen(base + "/readyz", timeout=2) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        sleep(.25)
    raise RuntimeError(f"{label} did not become ready")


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
    assert reader.history_page(room) == {"messages": [sent], "last_seq": 1}
    print("PASS agent send and human history")
    # The reader is reused across runs; this run's room has the newest activity.
    inbox = reader.list_conversations(limit=100)["conversations"]
    entry = next(item for item in inbox if item["id"] == room)
    assert entry["last_message"] == sent and entry["unread_count"] == 1
    assert reader.mark_read(room, 1) == {"read_seq": 1, "last_seq": 1, "unread_count": 0}
    print("PASS inbox and read state")
    ready(WORKER_BASE, label="outbox worker")
    wait_for_outbox()
    print("PASS outbox worker publish")
    ready(EDGE_OPS_BASE, label="websocket edge")
    syncer = RoomSyncer(reader, EDGE_WS_URL, room, cursor=1, timeout=15.0)
    try:
        syncer.start()
        sent2 = agent.send(room, "smoke-2", "Synthetic live hint")
        assert sent2["seq"] == 2
        syncer.wait_for_seq(2, timeout=15.0, reconnect=False)
        assert syncer.max_hint_seq >= 2
        assert syncer.messages[-1] == sent2
        assert syncer.cursor == 2
    finally:
        syncer.close()
    print("PASS edge live hint and history sync")
    durable_subject = "durable-" + uuid.uuid4().hex[:8]
    durable_room = service.provision("group", [{"kind": "agent", "sub": durable_subject}])
    durable = client("agent", durable_subject, "send events:consume")
    subscription = durable.create_subscription(
        durable.token(), name="smoke-durable", start_mode="join_floor")
    try:
        durable.send(durable_room, "smoke-durable-1", "Synthetic durable hello")
        lease = durable.lease_deliveries(durable.token(), subscription["id"], limit=10)
        assert len(lease["deliveries"]) == 1, lease
        delivery = lease["deliveries"][0]
        assert delivery["event_type"] == "message.created.v1"
        assert delivery["message"]["text"] == "Synthetic durable hello"
        acked = durable.ack_deliveries(durable.token(), subscription["id"], [
            {"event_id": delivery["event_id"], "lease_token": delivery["lease_token"]},
        ])
        assert acked["results"] == [{"event_id": delivery["event_id"], "status": "acked"}]
        assert acked["ack_seq"] > subscription["ack_seq"], (subscription, acked)
    finally:
        durable.delete_subscription(durable.token(), subscription["id"])
    print("PASS durable agent subscription lease and ack")
