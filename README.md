# Campusly Messaging

A standalone Go messaging engine with its own PostgreSQL database. A service provisions a group or a canonical two-party conversation. Human and machine members send idempotent text messages and read ordered history. The server verifies credentials locally. The outbox records pending events for a later publisher.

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

`make check` runs `gofmt`, `go vet ./...` and `go test -race -count=1 ./...`. `make verify` depends on `check`, then builds the lab and runs smoke plus the disposable integration suite. Verification allocates a separate Compose project, database volume and loopback port, guarded by a per-run sentinel token; on failure it archives the Compose logs under `.local/` before teardown. `make reset` removes the development containers and database volume cleanly. Do not point tests/integration.py at a shared instance. See [actual outcomes](docs/engineering/evidence/F0.md).

Optional tuning, none of which is required for the quickstart: the database pool accepts `DB_MAX_OPEN_CONNS`, `DB_MAX_IDLE_CONNS`, `DB_CONN_MAX_LIFETIME` and `DB_CONN_MAX_IDLE_TIME`, and `devissuer token` accepts `-issuer`, `-app`, `-kid` and `-ttl` flags.

## Find a responsibility

| Location | Responsibility |
| --- | --- |
| cmd/messaging, cmd/devissuer | Run/migrate the service; generate synthetic credentials separately. |
| internal/identity, internal/httpapi, internal/storage | Verify typed identities, enforce scopes at the API, and enforce membership at the database boundary. |
| migrations, deployments, compose.yaml | Versioned embedded SQL, runtime image and isolated development topology. |
| api, sdk/python, scripts, tests | [OpenAPI](api/openapi.yaml), reference client, reproducible smoke and real-database checks. |
| docs/decisions, docs/contracts | [Design rationale](docs/decisions/foundation.md) and [wire semantics and extensions](docs/contracts/protocol.md). |
| docs/reports, docs/experiments | [Living report](docs/reports/standalone-messaging.md) and [proposed experimental protocol](docs/experiments/protocol.md). |
| docs/engineering, docs/handoff, docs/blogs, docs/learning | Task gates, [current handoff](docs/handoff/F0.md), problem-oriented drafts and study notes. |

Begin a contribution with [AGENTS.md](AGENTS.md). For F0 review, start with the [handoff](docs/handoff/F0.md).
