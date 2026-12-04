# F0 Fix Plan

Authoritative, deduplicated plan for the post-review F0 hardening pass. It partitions all actionable findings from the consolidated review document into four strictly non-overlapping workstreams that can execute in parallel without touching the same file.

## 1. Overview & Source Inventory

Three independent reviews of the F0 revision (`920bed7`) were consolidated into a single document, [`docs/reviews.md`](docs/reviews.md). No separate `reviews/` directory exists; all three reviews live in that one file. The consolidation:

- Deduplicated findings that appeared in two or three reviews (the verification gate gap, the disposable-harness guard, the `READ COMMITTED` membership race, clock-skew leeway, migration maturity, readiness layering, image pinning and several coverage gaps).
- Dropped purely stylistic nitpicks that carry no functional benefit (see section 4).
- Separated cleanly between out-of-scope F1–F5 decisions that require owner or milestone authority (see section 5) and the actionable F0 hardening work that can be executed now.
- Partitioned the actionable fixes into four strictly non-overlapping file groups so four sub-agents can work in isolated worktrees simultaneously (see section 3).

Findings carry a priority from the review legend: P0/P1 are correctness, concurrency, security and verification-gate issues that must land before the next verification claim; P2 are architecture, observability, security and maturity items to land before F1.1 or shared use; P3 are scaling, reproducibility and test-coverage items.

## 2. Prioritized Actionable Findings (Deduplicated)

### P0 / P1 — Correctness, Concurrency, Security & Verification Gate

**P1-1 — PostgreSQL `READ COMMITTED` race trap in `Store.Send`** (`internal/storage/messages.go:35-36`).
The single statement `SELECT last_seq FROM conversations c JOIN members m ... FOR UPDATE OF c` locks only `conversations`. Under `READ COMMITTED`, once a concurrent member removal (which locks `c` and deletes from `members`) commits, a `Send` that began its statement earlier wakes up holding the `c` lock but does not re-check `members`: it proceeds and commits a message from a member whose removal already committed. Adding `OF c, m` instead risks deadlocks because the planner may visit `m` first.
*Fix:* split into two statements inside the transaction — (1) locked `SELECT ... FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE`, then (2) a fresh-snapshot membership select — enforcing a strict `c -> m` lock order. Add a real-database ordering-barrier race test to `tests/integration.py` proving a concurrent removal + send cannot bypass membership.

**P1-2 — `make verify` omits Go unit tests, `go vet` and `gofmt`** (`Makefile`, `scripts/verify.sh`).
`verify` runs only prepare, smoke and the Python integration suite; the identity trust-boundary test and static analysis are separate manual commands. A regression in `identity.Verify` can pass `make verify` because the integration suite uses valid dev tokens.
*Fix:* add a `make check` target running `gofmt -l` (non-empty output fails), `go vet ./...` and `go test -race -count=1 ./...`; make `verify` depend on `check`.

**P1-3 — Disposable verifier guard relies only on the `COMPOSE_PROJECT_NAME` regex** (`scripts/verify.sh`, `tests/integration.py`).
`integration.py` accepts any project name matching `msg-f0-...` and then runs `ALTER TABLE` and inserts. A matching shared project would be mutated.
*Fix:* fail closed using a per-run sentinel file/token created by `verify.sh` plus a Compose project label check before any SQL. Preserve Compose logs on failure (archive under `.local/`) before teardown so failure evidence survives cleanup.

**P1-4 — `.local/dev.env` is world-readable** (`scripts/prepare.sh`).
Despite `umask 077`, the directory's POSIX default ACLs leave `.local/dev.env` at `0664` (`-rw-rw-r--+`).
*Fix:* explicit `chmod 600 .local/dev.env`, plus `chmod 700 .local/issuer` and `chmod 600` on `signing.key`.

**P1-5 — Startup skips DB reachability and schema compatibility check** (`cmd/messaging/main.go`, `migrations/migrate.go`; required by `docs/engineering/constitution.md:13`).
Startup calls the lazy `sql.Open` and immediately binds and serves; schema compatibility (`v == 1`) is only consulted when a client hits `GET /readyz`, so `/v1/*` can serve against an unmigrated or incompatible future schema if traffic reaches the port directly.
*Fix:* centralize `CheckCompatibility` and the supported schema version range in `migrations` and run reachability plus compatibility before `net.Listen`.

### P2 — Architecture, Observability, Security & Maturity

**P2-1 — Readiness and observability cross layers and drop error categories** (`internal/httpapi/api.go`, `cmd/messaging/main.go`).
`/readyz` queries `Store.DB` directly from HTTP, and logging records only `storage operation failed` — no timeout/canceled/SQLSTATE classification and no structured per-request outcomes.
*Fix:* decouple `httpapi` from the concrete store behind a narrow `Store` interface plus a `ReadyCheck`; log sanitized error categories (`timeout`, `canceled`, `sqlstate_XXXXX`) and structured per-request outcomes (operation, status, duration) — never tokens, bodies, IDs or DSNs; add Prometheus `# HELP` lines and outcome counters; reject unknown and duplicate query parameters with `400`; return JSON `404`/`405` on unmatched routes and methods instead of the plain-text `ServeMux` defaults.

**P2-2 — Migration runner maturity** (`migrations/migrate.go`).
The runner is a single `switch` with one embedded file: no checksums, no ordered registry, no concurrent-migrator test, and the schema-version constant is duplicated in `httpapi`.
*Fix:* ordered migration registry with SHA-256 checksums; backward-compatible `checksum` (nullable) and `applied_at` (defaulted) columns on `schema_versions`; `CheckCompatibility` range check as the single source of truth; unit tests plus a concurrent-migrator test.

**P2-3 — JWT clock-skew leeway and strict ASCII space scope splitting** (`internal/identity/identity.go`).
`iat` is validated with zero leeway, so any issuer/verifier skew becomes intermittent 401s on multi-host deployments, and `Claims.Allows` splits scopes on all Unicode whitespace rather than exact ASCII spaces.
*Fix:* bounded `ClockLeeway = 5s` while preserving the ten-minute maximum lifetime cap; `strings.Split(c.Scope, " ")` so tabs, newlines and Unicode whitespace are rejected; full `Load`/`Allows`/leeway unit tests.

**P2-4 — DB connection pool hygiene and `postgresql://` DSN support** (`cmd/messaging/main.go`).
Pool sizes are hardcoded with no `ConnMaxLifetime`/`ConnMaxIdleTime`, risking stale connections across database restarts or proxies, and `postgresql://` DSNs are rejected.
*Fix:* accept both `postgres://` and `postgresql://`; set `ConnMaxLifetime` and `ConnMaxIdleTime` with optional environment tuning.

### P3 — Scaling, Reproducibility & Test Coverage

**P3-1 — Storage write-path scaling** (`internal/storage/conversations.go`).
`Create` performs up to 64 individual member-insert round-trips per group, and idempotent DM reprovisioning takes a write lock on the conversation row via `DO UPDATE`, contending with `Send`.
*Fix:* a single `INSERT ... SELECT ... FROM unnest(...)` batch insert for members; avoid the `DO UPDATE` write lock when the conversation row already exists.

**P3-2 — Reproducibility & container hardening** (`compose.yaml`, `Makefile`, `scripts/smoke.py`, `cmd/devissuer/main.go`).
*Fix:* pin `postgres:15-alpine@sha256:5fe8ca7fc662071188c30271cb870d1ce9a6ec4578c934b064697ae77a9241e1` (digest recorded in `docs/engineering/evidence/F0.md`); add `read_only: true`, `cap_drop: [ALL]` and `no-new-privileges:true`; add `make reset` that cleanly removes the development containers and database volume; derive the smoke port from Compose when `MESSAGING_PORT` is unset; add optional `-issuer`/`-app`/`-kid`/`-ttl` flags to `devissuer token`.

**P3-3 — Test coverage gaps** (`internal/httpapi/api_test.go`, `internal/storage/storage_test.go`, `migrations/migrate_test.go`, `cmd/messaging/main_test.go`, `cmd/devissuer/main_test.go`, `internal/identity/identity_test.go`, `tests/integration.py`).
Claims documented but less tested than implied. Cover: concurrent reversed DM provisioning; pre-join open history readability after an open join; `service` principals as members; same-subject/different-kind direct pairs; `public/managed` join denial; payload size/NUL/blank-text bounds; invalid JWTs through the HTTP boundary; concurrent migrators; and `/healthz` staying 200 while `/readyz` returns 503 under an incompatible schema.

## 3. Strictly Non-Overlapping Workstream Partition

Each workstream owns a disjoint file set and executes in an isolated worktree. No file appears in two workstreams.

| Workstream | Owner | Files |
| --- | --- | --- |
| **WS1** — Complex / cross-file architecture fixes | Gemini 4 Neon / Antigravity | `migrations/migrate.go`, `migrations/migrate_test.go`, `cmd/messaging/main.go`, `cmd/messaging/main_test.go`, `internal/httpapi/api.go`, `internal/httpapi/api_test.go` |
| **WS2** — Core logic bugs & multi-file refactors | GPT-6.2 Sol / Codex | `internal/storage/messages.go`, `internal/storage/conversations.go`, `internal/storage/storage_test.go`, `Makefile`, `compose.yaml`, `scripts/prepare.sh`, `scripts/verify.sh`, `scripts/smoke.py`, `tests/integration.py` |
| **WS3** — Isolated fixes, utilities & unit tests | DeepSeek V4.1 Flash / OpenCode go | `internal/identity/identity.go`, `internal/identity/identity_test.go`, `cmd/devissuer/main.go`, `cmd/devissuer/main_test.go` |
| **WS4** — Plan & documentation cleanup | GLM-5.3 Flash / OpenCode go | `FIX_PLAN.md`, `README.md`, `api/openapi.yaml`, `docs/contracts/protocol.md` |

Coverage: P1-1 → WS2; P1-2, P1-3, P1-4, P3-1, P3-2 (compose/Make/scripts parts) → WS2; P1-5, P2-1, P2-2, P2-4 → WS1; P2-3, P3-2 (devissuer flags) → WS3; P3-3 is distributed over each workstream's own test files; this document, the README, the OpenAPI error inventory and the contract leeway note → WS4.

### Cross-workstream interface contracts

To keep parallel edits mergeable, all workstreams preserve these seams:

- **`storage.Store` signatures are preserved.** WS1 and WS2 must not change the exported `Store` method signatures that `httpapi` and `cmd/messaging` consume; the `Send` fix (P1-1) is internal to `internal/storage`.
- **`httpapi` uses a narrow `Store` interface plus `ReadyCheck`.** WS1 introduces the decoupling (P2-1); WS2 and WS3 need not know about it, and `storage` keeps compiling unchanged behind it.
- **`migrations.schema_versions` keeps `checksum` nullable and `applied_at` defaulted.** The backward-compatible columns (P2-2) mean the F0 synthetic tests and the existing integration suite remain compatible without a fixture migration.
- **`go.mod`, `go.sum` and `migrations/001_foundation.sql` remain untouched.** No workstream adds dependencies or edits the foundation migration; schema changes belong to F1+ (section 5).

## 4. Dropped Stylistic Nitpicks (not scheduled)

- Moving `migrations/` under `internal/migrations/` — organizational churn conflicting with the documented F0 layout, no functional benefit.
- Applying the strict `[A-Za-z0-9._-]+` regex to `issuer` in `identity.Load` — would break standard URL-form JWT issuers such as `https://issuer.example.com`.
- Standalone cosmetic variable-naming remarks — cleaned up incidentally only inside files that a workstream already refactors for a real finding.

## 5. Deferred Out-of-Scope Items (F1–F5 Milestones / Owner Decisions Required)

These require milestone authority or owner decisions and are deliberately excluded from the hardening pass:

- **F1.1 membership lifecycle decisions:** removal versus idempotent-retry policy (a removed sender's committed message currently returns 404 on retry); membership timestamps/audit schema (`joined_at`, `joined_seq`, `left_at`, backfill rule for existing rows); manager bootstrap and last-manager rule; open-group rejoin history boundary; open-group member cap and ingress rate limit.
- **F2+ schema and deployment:** `created_at` on `conversations`/`members`/`messages`; partial index on `outbox (created_at, id) WHERE published_at IS NULL` before the F2.1 dispatcher; retention/deletion policy; split `migrator`/`app` database roles; container CA roots for TLS PostgreSQL/Redis; separate authenticated `/metrics` listener.
- **F3/F5 performance-gated choices (measure first):** migrating `lib/pq` to `pgx/v5/stdlib`; `messages.id` UUIDv4 B-tree write amplification; hot-room lock contention instrumentation.
- **Contract/report owner decisions:** report title reframing (`docs/reports/standalone-messaging.md`) and the F1.1 versus F2.1/F3.1 prioritization call before the December 8 submission target. *(Update: strict single-audience JWT verification—exact `["campusly-messaging-v1"]`—was subsequently adopted in the follow-up hardening pass and aligned in `docs/contracts/protocol.md`.)*

## 6. Verification, Escalation & Final Regression Protocol

- Every sub-agent runs build and tests in its own worktree before reporting: `gofmt -l` (empty output), `go vet ./...`, `go test -race -count=1 ./...`, `go build ./...`; WS2 additionally runs `make verify`.
- **Two-strike escalation:** if any Flash sub-agent fails verification twice, the work is re-delegated to GPT-6.2 Sol.
- After all workstreams merge, a final read-only regression check with DeepSeek V4.1 Flash or GLM-5.3 Flash re-runs the full verification suite on the integrated result and confirms no workstream broke another's seam.
