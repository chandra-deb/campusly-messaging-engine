# Split-role cluster deployment

The measurement topology for F3.2. Each role is a separate Compose
project on its own guest. The only paths between guests are the provider
VPC rules created by `scripts/f3.2/freestyle.py`, so a role that has no
rule cannot reach a data port even if it knows the address.

| Guest | Compose file | Services | Published |
| --- | --- | --- | --- |
| postgres | `compose.postgres.yaml` | db | `<DB_BIND>:5432` |
| redis | `compose.redis.yaml` | redis | `<REDIS_BIND>:6379` |
| api | `compose.api.yaml` | migrate, api, worker, ingress | `<PROXY_BIND>:18080`, loopback 8091 |
| edge | `compose.edge.yaml` | edge | `<EDGE_BIND>:8092`, loopback 8093 |

```mermaid
flowchart LR
    C["Controller<br/>issuer key only"] -->|"prepare over HTTPS"| I["Managed TLS ingress"]
    G["Generator<br/>f3load + run dir"] -->|"HTTPS / WSS"| I
    I --> P["ingress proxy<br/>api guest :18080"]
    P -->|"HTTP"| A["api :8090"]
    P -->|"WS upgrade<br/>private VPC"| E["edge :8092"]
    A --> D[("PostgreSQL")]
    W["worker"] --> D
    W -->|"publish"| R[("Redis")]
    R -->|"subscribe"| E
```

## Environment contract

The driver renders one env file per role into the journal's private
directory. Secrets are generated once with mode 0600 and never committed.
Each file is complete for its role; the Compose files fail fast on a
missing value rather than falling back to a default.

`deployments/cluster/ingress_proxy.py` forwards bytes unchanged. It
routes a request to the edge only when it carries `Upgrade: websocket`,
which every WebSocket handshake does; everything else goes to the API on
the same host. It terminates nothing, because the managed ingress already
terminated TLS.

## Operating it

```bash
# 1. Create the five guests and keep the journal.
python3 -B scripts/f3.2/freestyle.py create --mode cluster --seconds 4500 \
  --free-plan-confirmed --key-file KEY --journal CLUSTER/private/journal.json

# 2. Build the pinned image, ship the roles, start them in dependency order.
export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
bash scripts/prepare.sh && make f3load
python3 -B scripts/f3.2/cluster.py deploy --key-file KEY --journal CLUSTER

# 3. Publish the TLS route to the proxy, then run one trial on the generator.
python3 -B scripts/f3.2/cluster.py route --key-file KEY --journal CLUSTER
python3 -B scripts/f3.2/cluster.py trial --key-file KEY --journal CLUSTER

# 4. Tear down and confirm the inventory is empty.
python3 -B scripts/f3.2/freestyle.py down --key-file KEY --journal CLUSTER/private/journal.json
python3 -B scripts/f3.2/freestyle.py inventory --key-file KEY
```

`trial` prepares the rooms on the controller, because the issuer signing
key never leaves it, then ships only the public run directory, the
compiled client, the short-lived client config and `trial.py` to the
generator. The generator runs the trial, the driver collects the run
directory and seals it on the controller.

## Validating before spending quota

`loopback_smoke.sh` runs the same four roles on one host with the same
environment variables, then drives a functional trial through the
proxy. It catches wiring defects without provider quota:

```bash
bash deployments/cluster/loopback_smoke.sh
```

It asserts that the proxy reaches the API, that the trial exits cleanly,
that the canonical audit completes, and that the accepted write count
equals the canonical history length. Its artifacts are disposable and
make no capacity claim.

The Compose files can be checked without a cluster once an env file
exists for a role:

```bash
docker compose --env-file CLUSTER/private/api.env \
  -p f32-api -f deployments/cluster/compose.api.yaml config -q
```

## Known gaps

- Resource telemetry is a separate workstream; the worker and edge
  operations ports are published on guest loopback only, ready for a
  role-local collector, and no collector is wired here.
- The engine image is built once on the controller and shipped with
  `docker save`, so both engine guests run identical bytes. Loading it
  needs roughly 30 MB of transfer per engine guest.
- The ingress proxy is a lab shim, not a production edge. It has no
  request limits and relies on the managed ingress for TLS and for
  external admission.
- Migrations run once at stack start. A changed migration on a running
  disposable database needs a fresh volume.
