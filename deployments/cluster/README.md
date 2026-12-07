# Split-role cluster deployment

The measurement topology for F3.2. Each role is a separate Compose
project on its own guest. The only paths between guests are the provider
VPC rules created by `scripts/f3.2/freestyle.py`, so a role that has no
rule cannot reach a data port even if it knows the address.

| Guest | Compose file | Services | Published |
| --- | --- | --- | --- |
| postgres | `compose.postgres.yaml` | db | `<DB_BIND>:5432` |
| redis | `compose.redis.yaml` | redis | `<REDIS_BIND>:6379` |
| api | `compose.api.yaml` | migrate, api, worker, ingress | `<PROXY_BIND>:18080`, loopback 8091 and 8094 |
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

`deployments/cluster/proxy` is a Go reverse proxy built as a static
binary in a `scratch` image. It routes `/v1/ws` to the edge, every other
`/v1/*` request to the API, and answers anything else itself, so the
public listener is not a general relay to either upstream. It exposes
`/healthz`, `/readyz` and `/metrics` on a loopback-only administration
listener, and drains normal requests before closing hijacked WebSocket
tunnels at shutdown.

It accepts only private or loopback **IP-literal** upstreams, so the API
is addressed over a fixed compose network (`172.31.240.10`) rather than a
service name. The managed ingress already terminated TLS; the proxy
forwards bytes and adds no TLS.

```bash
cd deployments/cluster/proxy && go test -race ./...
```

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

# A pilot uses an explicit plan and identity. Reset the disposable database
# between paired blocks: the volume is recreated (init-db.sh runs again), the
# one-shot migration is applied, and the long-lived roles are recreated.
python3 -B scripts/f3.2/cluster.py reset --key-file KEY --journal CLUSTER
python3 -B scripts/f3.2/cluster.py trial --key-file KEY --journal CLUSTER \
  --plan CLUSTER/private/plan-pilot.json --run-kind pilot \
  --cell C --rep 0 --seed 101

# 4. Tear down and confirm the inventory is empty.
python3 -B scripts/f3.2/freestyle.py down --key-file KEY --journal CLUSTER/private/journal.json
python3 -B scripts/f3.2/freestyle.py inventory --key-file KEY
```

`trial` prepares the rooms on the controller, because the issuer signing
key never leaves it, then ships only the public run directory, the
compiled client, the short-lived client config and `trial.py` to the
generator. The generator runs the trial, the driver collects the run
directory and seals it on the controller.

## Telemetry

The trial starts one `scripts/f3.2/telemetry/collector.py` per role
before the client runs and stops it afterwards. Records land in
`<run-dir>/telemetry/<role>.jsonl`, inside the sealed evidence, so a run
carries its resource samples instead of leaving them to be re-derived.

Each role gets a `telemetry-<role>.env` holding only `F3_PG_DSN` and
`F3_REDIS_URL`, both read-only: the broker user is `monitor`, which may
not publish or subscribe. The API host also scrapes the worker and proxy
operations endpoints, and the edge its own. The generator carries no
service credential, only cgroup and `/proc` counters.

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

`verify_static.py` checks the least-privilege and topology invariants
without a cluster, and resolves every Compose file:

```bash
python3 -B deployments/cluster/verify_static.py
```

It asserts that no role receives a credential it has no use for, that
data ports bind the private address while the proxy listens on all
interfaces, and that the edge upstream is a private IP URL.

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
- The ingress proxy is a lab component, not a production edge. It has no
  request-rate limiting and relies on the managed ingress for TLS and
  for external admission. Its image is `scratch` with no shell, so
  container healthchecks are impossible; the driver polls `/readyz` from
  the host instead.
- Migrations run once at stack start. A changed migration on a running
  disposable database needs a fresh volume.
