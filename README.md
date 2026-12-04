# Campusly Messaging

A standalone Go messaging engine with its own PostgreSQL database. A service provisions a group or a canonical two-party conversation. Human and machine members send idempotent text messages, read ordered history, and can leave a group; an app-scoped service can remove members and assign roles. F1.2 adds expiring single-use invitations, public discovery of group structure, and a durable provisioning key that makes group-creation retries safe. F2.1 adds the durable outbox worker: the same static binary runs `messaging worker`, which claims committed outbox rows under a lease, publishes a metadata-only Hint v1 to Redis Pub/Sub, and marks PostgreSQL only after the broker accepts the publish. The server verifies credentials locally. PostgreSQL remains the sole source of truth; hints are transient, at-least-once wake-up signals.

F1.1 enforces group lifecycle at the database boundary: removal and a racing send share one commit order, the last manager cannot be orphaned, and an in-flight history read keeps a single MVCC snapshot without blocking writers. F1.2 closes admission and discovery at the same boundary: an acceptance that waits past its invitation's expiry admits nobody, an accepted invitation cannot be revoked as if it were still pending, a keyed retry returns the original group or `409 key_conflict`, and public discovery exposes only structural group metadata with microsecond keyset pagination. F2.1 closes the commit-to-hint handoff: the API stays independent of Redis, a broker outage does not block commits, a worker killed between publish and mark recovers through an expired lease and republishes the same `event_id`, stale lease tokens cannot mutate reclaimed rows, and a zero-subscriber publish marks the row instead of pinning the backlog. Hint v1 delivery is at-least-once and may arrive out of `seq` order; Redis Pub/Sub is ephemeral, so consumers must deduplicate by `event_id` and sync canonical order from `GET /v1/conversations/{id}/messages?after=<cursor>`.

## Start a local instance

Prerequisites are Go 1.25 or compatible newer toolchain, Make, OpenSSL, Python 3, and a running Docker Engine with Compose v2+. The dev scripts target a Linux container with the build host's CPU architecture. On the founding workstation the cached toolchain can be added to PATH when go is missing:

```bash
cd ~/Projects/campusly-messaging
command -v go >/dev/null || export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
make up
make smoke
make down
```

The API binds to 127.0.0.1:18094 on the host and the worker's operational endpoints bind to 127.0.0.1:18095 (container port 8091); set `MESSAGING_PORT` or `MESSAGING_WORKER_PORT` to choose different loopback ports. PostgreSQL and Redis have no published host ports. The startup creates a development signing key and random database and Redis passwords in ignored `.local/`, builds the static server, and starts the database, migration job, API and worker. `.local/dev.env` is written mode `600` and includes `MESSAGING_PASSWORD`, `DB_ADMIN_PASSWORD`, `REDIS_PASSWORD` and `REDIS_TEST_PASSWORD`; keep it with the development volume across restarts. Redis 8.6.1 runs non-root (`999:1000`) with `read_only: true`, `cap_drop: ALL`, `no-new-privileges`, a `tmpfs` at `/data`, no host port, `save ""` and `appendonly no`, and receives its ACL file on stdin so no password appears in `argv` (`user default off` plus a least-privilege `worker` user scoped to `&messaging:v1:app:demo:conv:* -@all +ping +publish`). On `main`, `make up` uses the Compose project `campusly-messaging-dev`; on any other Git branch or checked-out tag, `Makefile` automatically derives a branch-scoped project name (`campusly-messaging-<ref>`, check with `make project` or override via `COMPOSE_PROJECT_NAME`) so switching branches isolates each branch's PostgreSQL volume and schema version. Run `make down` before switching branches on the same host port. The API container mounts only the public key file. Smoke creates a fresh synthetic group, sends one message as an agent, reads it as a human, and confirms the outbox worker publishes the hint. Down preserves the development volume.

To inspect the worker in the running lab:

```bash
curl -fsS http://127.0.0.1:18095/healthz
curl -fsS http://127.0.0.1:18095/readyz
curl -fsS http://127.0.0.1:18095/metrics | grep '^messaging_outbox_'
```

`/healthz` reports process liveness, `/readyz` additionally checks schema v4 compatibility and an authenticated Redis `PING`, and `/metrics` exposes the three outbox gauges and fourteen counters. These are operational surfaces, not part of the `/v1` client API.

## Reproduce the focused checks

Ensure `go` is on `PATH` first (use the `export PATH=...` command above if running with the workstation's cached toolchain):

```bash
make check
make verify
```

`make check` runs `gofmt`, `go vet ./...`, `go test -race -count=1 ./...` and the Python SDK unit tests in `tests/test_sdk.py`. At `3658167` it passed 106 top-level Go tests across all eight packages under `-race` plus 22/22 SDK tests. `make verify` depends on `check`, then builds the lab and runs smoke (`PASS agent send and human history`, `PASS outbox worker publish`), the SDK tests and the disposable integration suite, including the F1.1 group leave, removal, role and revocation-race checks, the F1.2 invitation, public-discovery, keyed-provisioning, expiry-race and v1/v2→v3 upgrade checks, and the F2.1 outbox hint, broker-outage, `SIGKILL` crash-barrier, two-worker fencing, Redis ACL, constraint and v3→v4 upgrade checks. The full run passed 59/59 real-PostgreSQL and real-Redis integration tests (52 baseline + 7 F2.1) in 235.571s at `3658167`. Verification allocates a separate Compose project, database volume and loopback ports, guarded by a per-run sentinel token; on failure it archives the Compose logs under `.local/` before teardown. `make reset` removes the development containers and database volume cleanly. Do not point `tests/integration.py` at a shared instance. See the [F2.1 outcomes](docs/engineering/evidence/F2.1.md); the [F1.2 record](docs/engineering/evidence/F1.2.md), the [F1.1 record](docs/engineering/evidence/F1.1.md) and the historical [F0 record](docs/engineering/evidence/F0.md) remain the earlier baselines.

Optional tuning, none of which is required for the quickstart: the database pool accepts `DB_MAX_OPEN_CONNS`, `DB_MAX_IDLE_CONNS`, `DB_CONN_MAX_LIFETIME` and `DB_CONN_MAX_IDLE_TIME`. The worker accepts `APP_ID`, `DATABASE_URL`, `REDIS_URL`, `LISTEN_ADDR` and the validated `OUTBOX_LEASE_DURATION`, `OUTBOX_CLAIM_TIMEOUT`, `OUTBOX_PUBLISH_TIMEOUT`, `OUTBOX_MARK_TIMEOUT`, `OUTBOX_POLL_INTERVAL`, `OUTBOX_RETRY_BASE`, `OUTBOX_RETRY_MAX`, `OUTBOX_BROKER_COOLDOWN_BASE`, `OUTBOX_BROKER_COOLDOWN_MAX`, `OUTBOX_DRAIN_TIMEOUT` and `OUTBOX_STATS_TIMEOUT` overrides. `devissuer token` accepts `-issuer`, `-app`, `-kid` and `-ttl` flags. The [outbox decision](docs/decisions/outbox-delivery.md) lists every default and constraint.

## Find a responsibility

| Location | Responsibility |
| --- | --- |
| cmd/messaging, cmd/devissuer | Run the API, `migrate` and `worker` subcommands; generate synthetic credentials separately. |
| internal/identity, internal/httpapi, internal/storage | Verify typed identities, enforce scopes, lifecycle and invitation routes at the API, and enforce membership, lock order, expiry, provisioning identity and outbox lease state at the database boundary. |
| internal/outbox, internal/broker | Run the leased claim/publish/mark loop and the zero-dependency RESP2 hint publisher. |
| migrations, deployments, compose.yaml | Versioned embedded SQL (schema v4), runtime image, API and worker services, and the hardened ephemeral Redis topology. |
| api, sdk/python, scripts, tests | [OpenAPI](api/openapi.yaml), reference client, reproducible smoke and real-database checks including F2.1 outbox hint, outage, crash and fencing operations. |
| docs/decisions, docs/contracts | [Founding rationale](docs/decisions/foundation.md), [membership lifecycle](docs/decisions/membership.md), [invitations, discovery and provisioning](docs/decisions/invitations-discovery.md), [outbox delivery](docs/decisions/outbox-delivery.md), and [wire semantics and extensions](docs/contracts/protocol.md). |
| docs/reports, docs/experiments | [Living report](docs/reports/standalone-messaging.md) and [proposed experimental protocol](docs/experiments/protocol.md). |
| docs/engineering, docs/handoff, docs/blogs, docs/learning | Task gates, [current F2.1 handoff](docs/handoff/F2.1.md), [F2.1 evidence](docs/engineering/evidence/F2.1.md), problem-oriented drafts and study notes. |

Begin a contribution with [AGENTS.md](AGENTS.md). For F2.1 review, start with the [handoff](docs/handoff/F2.1.md), [outbox delivery decision](docs/decisions/outbox-delivery.md), [verification evidence](docs/engineering/evidence/F2.1.md), [the outbox that could not wait for Redis](docs/blogs/outbox-to-redis-hints.md), and [Chapter 3 of the learning pack](docs/learning/03-outbox-worker-and-redis-hints.md) (indexed from the [learning field guide](docs/learning/field-guide.md)). The F1.2 [handoff](docs/handoff/F1.2.md), [invitations decision](docs/decisions/invitations-discovery.md), [verification evidence](docs/engineering/evidence/F1.2.md), [invitations, discovery and the ghost room](docs/blogs/invitations-discovery-and-idempotent-provisioning.md) and [Chapter 2](docs/learning/02-invitations-discovery-and-idempotent-provisioning.md) remain the prior baseline; the F1.1 [handoff](docs/handoff/F1.1.md), [membership decision](docs/decisions/membership.md), [verification evidence](docs/engineering/evidence/F1.1.md), [last-authorized-write blog](docs/blogs/last-authorized-write.md) and [Chapter 1](docs/learning/01-group-lifecycle-and-revocation.md) remain historical, as do the [F0 handoff](docs/handoff/F0.md) and [F0 evidence](docs/engineering/evidence/F0.md).
