# Campusly Messaging

A standalone Go messaging engine with its own PostgreSQL database. A service provisions a group or a canonical two-party conversation. Human and machine members send idempotent text messages, read ordered history, and can leave a group; an app-scoped service can remove members and assign roles. F1.2 adds expiring single-use invitations, public discovery of group structure, and a durable provisioning key that makes group-creation retries safe. The server verifies credentials locally. The outbox records pending events for a later publisher.

F1.1 enforces group lifecycle at the database boundary: removal and a racing send share one commit order, the last manager cannot be orphaned, and an in-flight history read keeps a single MVCC snapshot without blocking writers. F1.2 closes admission and discovery at the same boundary: an acceptance that waits past its invitation's expiry admits nobody, an accepted invitation cannot be revoked as if it were still pending, a keyed retry returns the original group or `409 key_conflict`, and public discovery exposes only structural group metadata with microsecond keyset pagination.

## Start a local instance

Prerequisites are Go 1.25 or compatible newer toolchain, Make, OpenSSL, Python 3, and a running Docker Engine with Compose v2+. The dev scripts target a Linux container with the build host's CPU architecture. On the founding workstation the cached toolchain can be added to PATH when go is missing:

```bash
cd ~/Projects/campusly-messaging
command -v go >/dev/null || export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
make up
make smoke
make down
```

The API binds to 127.0.0.1:18094 on the host. Set MESSAGING_PORT to choose a different local port. PostgreSQL has no published host port. The startup creates a development signing key and random DB passwords in ignored .local/, builds the static server and starts the database, migration job and API. Keep .local/dev.env with the development volume across restarts. On `main`, `make up` uses the Compose project `campusly-messaging-dev`; on any other Git branch or checked-out tag, `Makefile` automatically derives a branch-scoped project name (`campusly-messaging-<ref>`, check with `make project` or override via `COMPOSE_PROJECT_NAME`) so switching branches isolates each branch's PostgreSQL volume and schema version. Run `make down` before switching branches on the same host port. The API container mounts only the public key file. Smoke creates a fresh synthetic group, sends one message as an agent, and reads it as a human. Down preserves the development volume.

## Reproduce the focused checks

Ensure `go` is on `PATH` first (use the `export PATH=...` command above if running with the workstation's cached toolchain):

```bash
make check
make verify
```

`make check` runs `gofmt`, `go vet ./...`, `go test -race -count=1 ./...` and the Python SDK unit tests in `tests/test_sdk.py`. `make verify` depends on `check`, then builds the lab and runs smoke plus the disposable integration suite, including the F1.1 group leave, removal, role and revocation-race checks and the F1.2 invitation, public-discovery, keyed-provisioning, expiry-race and v1/v2→v3 upgrade checks. Verification allocates a separate Compose project, database volume and loopback port, guarded by a per-run sentinel token; on failure it archives the Compose logs under `.local/` before teardown. `make reset` removes the development containers and database volume cleanly. Do not point tests/integration.py at a shared instance. See the [F1.2 outcomes](docs/engineering/evidence/F1.2.md); the [F1.1 record](docs/engineering/evidence/F1.1.md) and the historical [F0 record](docs/engineering/evidence/F0.md) remain the earlier baselines.

Optional tuning, none of which is required for the quickstart: the database pool accepts `DB_MAX_OPEN_CONNS`, `DB_MAX_IDLE_CONNS`, `DB_CONN_MAX_LIFETIME` and `DB_CONN_MAX_IDLE_TIME`, and `devissuer token` accepts `-issuer`, `-app`, `-kid` and `-ttl` flags.

## Find a responsibility

| Location | Responsibility |
| --- | --- |
| cmd/messaging, cmd/devissuer | Run/migrate the service; generate synthetic credentials separately. |
| internal/identity, internal/httpapi, internal/storage | Verify typed identities, enforce scopes, lifecycle and invitation routes at the API, and enforce membership, lock order, expiry and provisioning identity at the database boundary. |
| migrations, deployments, compose.yaml | Versioned embedded SQL (schema v3), runtime image and isolated development topology. |
| api, sdk/python, scripts, tests | [OpenAPI](api/openapi.yaml), reference client, reproducible smoke and real-database checks including F1.1 lifecycle and F1.2 invitation, discovery and provisioning operations. |
| docs/decisions, docs/contracts | [Founding rationale](docs/decisions/foundation.md), [membership lifecycle](docs/decisions/membership.md), [invitations, discovery and provisioning](docs/decisions/invitations-discovery.md), and [wire semantics and extensions](docs/contracts/protocol.md). |
| docs/reports, docs/experiments | [Living report](docs/reports/standalone-messaging.md) and [proposed experimental protocol](docs/experiments/protocol.md). |
| docs/engineering, docs/handoff, docs/blogs, docs/learning | Task gates, [current F1.2 handoff](docs/handoff/F1.2.md), [F1.2 evidence](docs/engineering/evidence/F1.2.md), problem-oriented drafts and study notes. |

Begin a contribution with [AGENTS.md](AGENTS.md). For F1.2 review, start with the [handoff](docs/handoff/F1.2.md), [invitations decision](docs/decisions/invitations-discovery.md), [verification evidence](docs/engineering/evidence/F1.2.md), [invitations, discovery and the ghost room](docs/blogs/invitations-discovery-and-idempotent-provisioning.md), and [Chapter 2 of the learning pack](docs/learning/02-invitations-discovery-and-idempotent-provisioning.md) (indexed from the [learning field guide](docs/learning/field-guide.md)). The F1.1 [handoff](docs/handoff/F1.1.md), [membership decision](docs/decisions/membership.md), [verification evidence](docs/engineering/evidence/F1.1.md), [last-authorized-write blog](docs/blogs/last-authorized-write.md) and [Chapter 1](docs/learning/01-group-lifecycle-and-revocation.md) remain the historical baseline; F0 remains at the [F0 handoff](docs/handoff/F0.md) and [F0 evidence](docs/engineering/evidence/F0.md).
