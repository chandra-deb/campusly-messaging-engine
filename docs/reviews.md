> **Historical review archive (pre-hardening F0 revision `920bed7`):** This document consolidates three independent read-only reviews of F0 at commit `920bed7`, before the post-review hardening pass tracked in [`FIX_PLAN.md`](../FIX_PLAN.md). Statements about the repository state—such as "six scenarios", "zero clock leeway", "only `internal/identity` has tests", and line numbers or local file paths—describe `920bed7` only and do not reflect subsequent hardening commits. See [`docs/engineering/evidence/F0.md`](engineering/evidence/F0.md) and [`docs/handoff/F0.md`](handoff/F0.md) for current verified behavior.

## Verdict

F0 is a coherent, deliberately narrow foundation. I found **no correctness or security defect in the implemented paths**: credential verification, scope and membership enforcement, the send transaction, and cross-app isolation all hold up. It is not production-ready, but the repository says so explicitly and names most of the gaps.

The main risks are not in the core transaction. They are in the **verification gate**, the **test harness's disposability guard**, and the **membership semantics that F1.1 must settle**.

## What I verified

- `go test -count=1 ./...` — passed; only `internal/identity` has tests.
- `go test -race -count=1 ./...` — passed.
- `go vet ./...` — clean.
- `gofmt -l` on all Go files — clean.
- `make verify` — passed: smoke plus six integration scenarios, including concurrent retries, rollback, restart and cross-app isolation; the disposable project was removed afterwards.
- `git status` — clean. Code at HEAD is identical to the evidence revision `9a6b8c0`; only documentation was added after it.

The Go toolchain was not on `PATH`; I used the cached toolchain path documented in the README. That works, but it is a setup sharp edge.

## Architecture

```text
Ed25519 JWT (pinned issuer / app / audience / kid)
        |
        v
httpapi.authorize  ->  scope check, UUID check, bounded JSON
        |
        v
storage            ->  app + conversation + membership enforced in SQL
        |
        v
PostgreSQL transaction:
  message + conversations.last_seq + outbox  (one commit)
```

| Layer | Responsibility |
| --- | --- |
| `internal/identity` | Local Ed25519 JWT verification, typed principals, scope parsing. No network dependency on Core. |
| `internal/httpapi` | Routing, authentication, request validation, stable error codes, health/readiness/metrics. |
| `internal/storage` | Conversation creation, open joins, membership-gated sends and history, idempotency, sequence allocation, outbox. |
| `migrations` | Embedded SQL, transactional migration, advisory lock, schema-version gate. |
| `cmd/messaging` | Configuration, migration command, HTTP server, graceful shutdown. |
| `cmd/devissuer` + `compose.yaml` | Synthetic issuer, isolated local lab, public-key-only API mount, no published DB port. |
| `api`, `sdk/python`, `scripts`, `tests` | OpenAPI contract, reference client, smoke and real-database checks. |
| `docs` | Constitution, ADR, protocol, handoff, evidence, report, experiments, teaching material. |

### What is strong

- **The trust boundary is the right one.** The service verifies asymmetric credentials locally, pins issuer/app/audience/key, rejects sender overrides, and never needs Core at request time. The development private key is kept away from the API container.
- **The F0 transaction is simple and correct for its claim.** The conversation row lock serializes sends; membership is checked in the same statement; `(sender, client_key)` makes replay deterministic; message, sequence and outbox commit atomically. The integration suite actually exercises the concurrent, rollback and restart cases rather than only the happy path.
- **Authorization is separated sensibly.** Scopes are checked at HTTP, resource membership in SQL, and hidden resources return 404 rather than leaking existence. Cross-app collision is tested with a real database.
- **The documentation discipline is unusually good.** `IMPLEMENTED`, `TESTED`, `OBSERVED`, `VERIFIED`, `PROPOSED` and `PENDING` are used consistently. The report avoids claiming performance results, and the historical Core evidence is kept separate.
- **Operational hygiene is appropriate for a lab.** Static binary, `scratch` image, non-root user, no DB host port, loopback-only API, generated local passwords, ignored secrets, bounded request body and text length.

## Findings

Priority legend: **P1** — fix before the next verification claim; **P2** — decide or fix before F1.1/shared use; **P3** — polish.

| Priority | Finding | Where | Suggested action |
| --- | --- | --- | --- |
| **P1** | **`make verify` does not run the Go trust-boundary test.** It runs only smoke and integration; the identity test and `go vet` are separate manual commands. A regression in `identity.Verify` could pass `make verify` because the integration suite uses valid dev tokens. | [Makefile:11](/home/chandra/Projects/campusly-messaging/Makefile:11), [scripts/verify.sh:8](/home/chandra/Projects/campusly-messaging/scripts/verify.sh:8), [identity_test.go:11](/home/chandra/Projects/campusly-messaging/internal/identity/identity_test.go:11) | Add a `check` target with `gofmt -l`, `go vet ./...`, `go test ./...`; make `verify` depend on it and run it in CI. |
| **P1** | **The “disposable” guard only checks a naming convention.** `integration.py` accepts any `COMPOSE_PROJECT_NAME` matching `msg-f0-...`, then runs `ALTER TABLE` and inserts. A matching shared project would be mutated. | [tests/integration.py:17](/home/chandra/Projects/campusly-messaging/tests/integration.py:17), [tests/integration.py:114](/home/chandra/Projects/campusly-messaging/tests/integration.py:114) | Require a sentinel variable/file created by `verify.sh`, or inspect Compose project labels, before any SQL; fail closed. |
| **P2** | **Removal versus idempotent retry is unresolved.** `Send` checks current membership before looking up `(sender, client_key)`. If a member is removed after a committed send but before retry, the retry gets 404 even though the message committed. This is a direct F1.1 decision. | [internal/storage/messages.go:35](/home/chandra/Projects/campusly-messaging/internal/storage/messages.go:35) | Decide whether a removed sender may replay their own committed key, return a distinct revocation/uncertain status, or document that removal makes the outcome unrecoverable. Add a removal-then-retry test. |
| **P2** | **Membership has no time or audit dimension.** There is no `joined_at`/`joined_seq`, `left_at`, or role-change audit. F0 intentionally lets open joiners read all history, but F1 cannot implement a pre-join history boundary or auditable removal/manager changes without a migration. | [migrations/001_foundation.sql:12](/home/chandra/Projects/campusly-messaging/migrations/001_foundation.sql:12), [docs/contracts/protocol.md:13](/home/chandra/Projects/campusly-messaging/docs/contracts/protocol.md:13) | Decide the F1 history policy; add `joined_seq` (or message timestamps), a membership audit table, and an explicit backfill rule for existing rows. |
| **P2** | **JWT verification has zero clock leeway.** `WithIssuedAt` plus no `WithLeeway` rejects a few seconds of issuer/verifier skew; in a multi-host deployment this becomes intermittent 401s. | [internal/identity/identity.go:85](/home/chandra/Projects/campusly-messaging/internal/identity/identity.go:85) | Add bounded leeway such as 30 seconds, keep the explicit `exp - iat` lifetime cap, and test future-`iat`/expiry boundaries. |
| **P2** | **Migration maturity.** The runner is a single `switch` with one embedded file, no checksum/ordered registry, and no concurrent-migrator test. Startup also discards the SQL cause behind `errors.New("messaging migration failed")`. | [migrations/migrate.go:29](/home/chandra/Projects/campusly-messaging/migrations/migrate.go:29), [cmd/messaging/main.go:42](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go:42) | Before F1.1: an ordered migration list with checksums and `applied_at`, a concurrent-migrator test, and wrapping/logging the cause without DSN or secrets. |
| **P2** | **Readiness and logging cross layers.** `/readyz` queries `Store.DB` directly from HTTP; only storage failures are logged, with no request ID or auth/denial outcome. This weakens layering and operability. | [internal/httpapi/api.go:37](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:37), [internal/httpapi/api.go:88](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:88), [internal/storage/conversations.go:18](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go:18) | Add `Store.SchemaVersion(ctx)` or a small health interface, plus request-scoped structured logging and status metrics. |
| **P3** | **Open joins bypass the 64-member provision cap and there is no rate limit.** A public/open group can grow without bound. Ingress limits are documented as future work, but the service has no policy. | [internal/storage/conversations.go:27](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go:27), [internal/storage/conversations.go:71](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go:71) | Enforce a configurable join cap under the conversation lock, or explicitly require ingress rate limits for shared deployment. |
| **P3** | **Reproducibility and failure-evidence polish.** Compose uses mutable `postgres:15-alpine`; `verify.sh` tears down the project on failure before logs can be captured; `migrations` sits outside `internal`; the dev port/PATH/volume setup has sharp edges. | [compose.yaml:10](/home/chandra/Projects/campusly-messaging/compose.yaml:10), [scripts/verify.sh:7](/home/chandra/Projects/campusly-messaging/scripts/verify.sh:7), [migrations/migrate.go:1](/home/chandra/Projects/campusly-messaging/migrations/migrate.go:1), [README.md:17](/home/chandra/Projects/campusly-messaging/README.md:17) | Pin the image digest, archive `docker compose logs` before teardown, move migrations under `internal`, add `make reset`, and derive the smoke port from Compose. |

## Coverage gaps

The integration suite is strong for what it covers. These claims are currently less tested than the documentation implies:

- **Concurrent direct-pair provisioning.** The code comment claims “reversed or concurrent” provisioning resolves to one ID; the test only checks sequential reverse order. See [conversations.go:58](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go:58) and [integration.py:57](/home/chandra/Projects/campusly-messaging/tests/integration.py:57).
- **Reading pre-join history after an open join.** The protocol promises older messages remain readable; the test only checks an empty history after joining. See [protocol.md:13](/home/chandra/Projects/campusly-messaging/docs/contracts/protocol.md:13) and [integration.py:69](/home/chandra/Projects/campusly-messaging/tests/integration.py:69).
- **Migration serialization and rollback.** The handoff claims a migration lock and transaction; there is no concurrent-migrator or failed-migration test. See [migrate.go:19](/home/chandra/Projects/campusly-messaging/migrations/migrate.go:19).
- **HTTP validation and error mapping.** There are no `httpapi` unit tests; integration covers the main paths, but not body-size limits, all invalid inputs, method handling or media types.
- **Readiness when the database is unavailable.** No test confirms `/healthz` stays 200 while `/readyz` returns 503.
- **Keyring loading.** `identity_test.go` constructs a `Verifier` directly; it does not test missing files, bad base64, bad key length, duplicate `kid` or an empty keyring.

## What this means for F1.1

The recommended F1.1 task is well chosen, but the design decisions should land before code:

1. **Lock order.** `Send`, `Join` and `Create` all lock the conversation row first. Removal must follow the same order or it will race sends. History is a single statement snapshot today, so an in-flight read can still see pre-removal membership; document that boundary explicitly.
2. **Removal and retry.** Decide whether a committed message remains recoverable after membership loss. The current order makes it a 404; that may be acceptable only if the contract says so.
3. **Membership schema.** If F1 wants “history after join” or auditable removals, add the time/sequence boundary and audit now. Backfilling existing `role=member` rows is straightforward; inventing the policy later is not.
4. **Manager bootstrap and last-manager rule.** Decide whether only an app-scoped service can appoint the first manager, whether managers can remove each other, and what happens when the last manager leaves.
5. **Open-group rejoin.** After removal, does rejoin restore old history or start a new membership boundary? The answer determines the schema.
6. **Tests.** Use the disposable PostgreSQL verifier for an ordering-barrier race, removal followed by retry, same-subject/different-kind denial, cross-app denial, and migration of existing rows.

## Report and schedule risk

The F0 report is honest, but the title says “Real-Time Messaging Infrastructure” and “Experimental Evaluation” while F0 contains no live delivery or performance result. The abstract explicitly says live delivery and performance remain research questions. If F2/F3 do not land by the freeze date, retitle or reframe the work as a standalone durable foundation and keep the historical study clearly separate. See [standalone-messaging.md:1](/home/chandra/Projects/campusly-messaging/docs/reports/standalone-messaging.md:1) and [standalone-messaging.md:52](/home/chandra/Projects/campusly-messaging/docs/reports/standalone-messaging.md:52).

There is also a prioritization tension: the F0 handoff recommends F1.1 next, while the roadmap marks F2.1/F3.1 as report-critical and the owner’s PDF deadline is December 8. That is an owner decision, but it should be made explicitly rather than letting F1.1 consume the report window by default. See [F0.md:25](/home/chandra/Projects/campusly-messaging/docs/handoff/F0.md:25) and [roadmap.md:29](/home/chandra/Projects/campusly-messaging/docs/engineering/roadmap.md:29).

## Bottom line

F0 is a sound, auditable foundation with unusually good evidence discipline. I would fix the two P1 gate issues, write the F1.1 membership ADR (removal/retry, history boundary, timestamps, manager bootstrap), and then implement F1.1. The core send transaction does not need redesign for F0; the next architectural work is membership lifecycle, not the message path.

No files were changed.


### Executive Summary

This repository is a clean, unusually disciplined F0 foundation (~550 LOC of Go total, two pinned dependencies in [go.mod](/home/chandra/Projects/campusly-messaging/go.mod)). The boundaries—offline asymmetric credential verification, app-scoped typed principals, single-transaction message/sequence/outbox commits, anti-enumeration 404s, and disposable Compose verification—are coherent and well-matched to [constitution.md](/home/chandra/Projects/campusly-messaging/docs/engineering/constitution.md) and [foundation.md](/home/chandra/Projects/campusly-messaging/docs/decisions/foundation.md).

There are **no major architectural flaws for F0**, but there is **one serious PostgreSQL concurrency landmine directly in the path of F1.1**, a couple of **constitution-vs-implementation gaps** (startup schema check, error observability), and several **setup, schema, and testing gaps** worth fixing before F1/F2/F3.

---

### What Works Well

- **Clear package & trust boundaries**: Entry points in [cmd/messaging/main.go](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go) and [cmd/devissuer/main.go](/home/chandra/Projects/campusly-messaging/cmd/devissuer/main.go), stateless Ed25519 verification in [identity.go](/home/chandra/Projects/campusly-messaging/internal/identity/identity.go), transport/scope mapping in [api.go](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go), transactional invariants in [conversations.go](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go) and [messages.go](/home/chandra/Projects/campusly-messaging/internal/storage/messages.go), and embedded transactional migrations in [migrate.go](/home/chandra/Projects/campusly-messaging/migrations/migrate.go).
- **Strong default HTTP & anti-enumeration posture**: Bounded server timeouts and 16 KiB header cap ([main.go:64](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go:64)), 64 KiB body cap with `DisallowUnknownFields()` and trailing-token rejection ([api.go:101-108](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:101-108)), `Cache-Control: no-store` on `/v1/*`, uniform `404 unavailable` for non-members/missing rooms/non-open joins, and a redirect-refusing reference client ([messaging.py:15-24](/home/chandra/Projects/campusly-messaging/sdk/python/messaging.py:15-24)).
- **Solid single-snapshot history read**: The `LEFT JOIN LATERAL` in [messages.go:67-70](/home/chandra/Projects/campusly-messaging/internal/storage/messages.go:67-70) atomically distinguishes "authorized empty page" (`200 []`) from "not a member" (`404`) in one statement using PK indexes on both `members` and `messages`.
- **Clean local lab isolation**: [Dockerfile](/home/chandra/Projects/campusly-messaging/deployments/Dockerfile) runs a static binary as non-root `65532:65532` in `FROM scratch`, mounts only `public.json:ro` (never `signing.key`), publishes no Postgres host port ([compose.yaml:9-40](/home/chandra/Projects/campusly-messaging/compose.yaml:9-40)), and [verify.sh](/home/chandra/Projects/campusly-messaging/scripts/verify.sh) confines fault injection to a random Compose project with cleanup on `EXIT`.
- **Strong engineering documentation & epistemic hygiene**: Clear separation between verified behavior ([evidence/F0.md](/home/chandra/Projects/campusly-messaging/docs/engineering/evidence/F0.md)), proposals ([protocol.md](/home/chandra/Projects/campusly-messaging/docs/contracts/protocol.md), [experiments/protocol.md](/home/chandra/Projects/campusly-messaging/docs/experiments/protocol.md)), and handoff/teach-back material.

---

### High-Priority Findings (Correctness, Concurrency & Contract Gaps)

#### 1. PostgreSQL `READ COMMITTED` race trap in `Send` (`FOR UPDATE OF c` does not re-check `members`)
In [messages.go:35-36](/home/chandra/Projects/campusly-messaging/internal/storage/messages.go:35-36):
```sql
SELECT last_seq FROM conversations c JOIN members m ON (m.app,m.conversation)=(c.app,c.id)
WHERE c.app=$1 AND c.id=$2 AND m.principal=$3 FOR UPDATE OF c
```
Under PostgreSQL's default `READ COMMITTED` isolation, **only `c` is row-locked**:
- When F1.1 adds concurrent member removal (which locks `c` `FOR UPDATE` and executes `DELETE FROM members`), a concurrent `Send` that begins its statement *before* the removal commits obtains a snapshot where `m` still exists and blocks waiting on `c`.
- Once the removal commits, `Send` acquires the lock on `c`. Because `m` is not locked (`OF c`, not `OF c, m`), PostgreSQL neither re-scans `members` (if `c` was only locked) nor re-fetches `m` during `EvalPlanQual` (even if `c` was updated). **`Send` will proceed and commit a message after the member removal has already committed.**
- Simply adding `OF c, m` risks deadlocks because the planner may visit `m` before `c`.
- **Recommendation**: Before or as part of F1.1, split this into two statements inside the transaction: (1) `SELECT last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE`, then (2) `SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3`. Acquiring the lock on `c` first guarantees the second statement takes a fresh `READ COMMITTED` snapshot strictly after any preceding lock holder commits, and enforces a fixed `c -> m` lock order. *(By contrast, `Join` in [conversations.go:73-76](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go:73-76) only queries `conversations` under `FOR UPDATE`, so EPQ re-checking of `admission='open'` works safely.)*

#### 2. Startup does not verify database reachability or schema compatibility before serving
[constitution.md:13](/home/chandra/Projects/campusly-messaging/docs/engineering/constitution.md:13) requires *"check compatibility before serving"*, but [main.go:30-71](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go:30-71) only calls `sql.Open` (which is lazy) and immediately binds and serves traffic. Schema compatibility (`v == 1`) is checked only when a caller hits `GET /readyz` ([api.go:33-42](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:33-42)), leaving `/v1/*` open to serve against an unmigrated or incompatible future schema if traffic reaches the port directly.

#### 3. Observability discards error categories and omits structured request logging
[constitution.md:15](/home/chandra/Projects/campusly-messaging/docs/engineering/constitution.md:15) calls to *"Log categories and operation outcomes in structured form."* Currently:
- [api.go:88](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:88) logs only `slog.Error("storage operation failed", "operation", scope)` — dropping whether the failure was `context.DeadlineExceeded`, a `pq.Error` SQLSTATE (e.g., constraint violation vs lock timeout vs connection loss), or a cancelled client request.
- [main.go:32,43,61](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go:30-62) similarly swallow the underlying error class on DB config, migration, and keyring load failures.
- There is no structured per-request outcome log (operation, status code, duration) without sensitive fields, making live debugging and F3/F5 fault attribution harder.

---

### Security, Identity & Operational Findings

1. **Zero clock-skew leeway on `iat` (`jwt.WithIssuedAt()`)**: [identity.go:85](/home/chandra/Projects/campusly-messaging/internal/identity/identity.go:85) validates `iat` with `golang-jwt/jwt/v5`'s default `0s` leeway. As soon as the issuer and verifier run on separate hosts (F5/F7), even 1 second of NTP skew ahead on the issuer will reject freshly minted credentials. Adding a small bounded leeway (e.g., `jwt.WithLeeway(5 * time.Second)`, keeping `TestTrustBoundary`'s `+30s` future test failing) avoids brittle cross-host failures.
2. **Multi-audience token acceptance & scope splitting**:
   - `jwt.WithAudience(Audience)` ([identity.go:85](/home/chandra/Projects/campusly-messaging/internal/identity/identity.go:85)) allows tokens whose `aud` array contains additional audiences alongside `campusly-messaging-v1`. This matches [protocol.md:7](/home/chandra/Projects/campusly-messaging/docs/contracts/protocol.md:7), though requiring a single exact audience is stricter against cross-service token replay (RFC 8725).
   - `Claims.Allows` ([identity.go:41](/home/chandra/Projects/campusly-messaging/internal/identity/identity.go:41)) uses `strings.Fields` (all Unicode whitespace) rather than strict ASCII space separation (`strings.Split(c.Scope, " ")`), minor drift from [protocol.md:7](/home/chandra/Projects/campusly-messaging/docs/contracts/protocol.md:7).
3. **`.local/dev.env` is world-readable (`0664`) on disk**: Even though [prepare.sh:3](/home/chandra/Projects/campusly-messaging/scripts/prepare.sh:3) sets `umask 077`, this directory has POSIX default ACLs (`-rw-rw-r--+`), leaving `.local/dev.env` world-readable, and `prepare.sh` does not run `chmod 600 .local/dev.env`.
4. **`FROM scratch` lacks CA certificates for future TLS connections**: [Dockerfile](/home/chandra/Projects/campusly-messaging/deployments/Dockerfile) is great for F0 (`sslmode=disable`), but once Messaging uses TLS to PostgreSQL (`sslmode=verify-full`), TLS Redis (F2), or remote HTTPS endpoints, missing `/etc/ssl/certs/ca-certificates.crt` will break verification. (Copying CA roots from a builder stage or using `gcr.io/distroless/static-debian12:nonroot` solves this while keeping the image minimal.)
5. **Known F0 operational caveats (already tracked in [F0.md](/home/chandra/Projects/campusly-messaging/docs/handoff/F0.md))**:
   - Runtime API connects as database owner `messaging` ([init-db.sh:5-6](/home/chandra/Projects/campusly-messaging/deployments/init-db.sh:5-6), [compose.yaml:7](/home/chandra/Projects/campusly-messaging/compose.yaml:7)) — split into `migrator` (DDL) vs `app` (DML-only) roles before shared use.
   - `/metrics` is unauthenticated on the same listener (`0.0.0.0:8090`, [api.go:43-46](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:43-46)), omits `# HELP` lines, and exposes only two aggregate counters (no status/operation breakdown, latency histograms, or `db.Stats()`).
   - Container hardening in [compose.yaml](/home/chandra/Projects/campusly-messaging/compose.yaml) could easily add `read_only: true`, `cap_drop: [ALL]`, and `security_opt: [no-new-privileges:true]` on `api`.

---

### Schema & Scalability Readiness (F1–F5)

1. **Missing `created_at` on `conversations`, `members`, and `messages`**: Only `outbox` has `created_at` ([001_foundation.sql:29](/home/chandra/Projects/campusly-messaging/migrations/001_foundation.sql:29)). Retention policies, UI timestamps, and F1 membership history boundaries (`joined_at` / join sequence) will need timestamps on core tables.
2. **Missing partial index on `outbox` for unpublished rows**: [001_foundation.sql:26-32](/home/chandra/Projects/campusly-messaging/migrations/001_foundation.sql:26-32) indexes only `(id)` and `(app, conversation, seq, event_type)`. F2.1's publisher polling `WHERE published_at IS NULL ORDER BY created_at` (and backlog-age monitoring) will sequentially scan the entire outbox unless a partial index such as `(created_at, id) WHERE published_at IS NULL` is added.
3. **Hardcoded schema equality (`v != 1`) blocks zero-downtime upgrades**: Schema version `1` is duplicated in [migrate.go:34-37](/home/chandra/Projects/campusly-messaging/migrations/migrate.go:34-37) and [api.go:37](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:37). Checking `v != 1` means any future backward-compatible migration (`v2`) will immediately mark all running `v1` replicas unready during a rolling deploy. Using a shared constant or `[minSupported, maxSupported]` range is cleaner.
4. **Database driver and pool hygiene**:
   - [go.mod:7](/home/chandra/Projects/campusly-messaging/go.mod:7) uses `github.com/lib/pq`, which has been in maintenance mode for years (upstream recommends `pgx/v5`). Keeping `database/sql` makes migrating to `pgx/v5/stdlib` straightforward before F3/F5 benchmarks.
   - [main.go:35-36](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go:35-36) hardcodes `MaxOpenConns(16)` and `MaxIdleConns(4)` with no `SetConnMaxLifetime` / `SetConnMaxIdleTime` (risking stale connections across DB restarts/proxies) and no env config for controlled F3/F5 experiments.
   - [main.go:27](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go:27) rejects `postgresql://` DSNs (only allows `postgres://`).
5. **Minor write-path scaling notes**:
   - `Create` loops up to 64 individual `INSERT INTO members` round-trips per group ([conversations.go:64-68](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go:64-68)); a single `INSERT ... SELECT ... FROM unnest(...)` reduces this to 1 round-trip.
   - `Create` for an existing DM uses `DO UPDATE SET direct_pair=EXCLUDED.direct_pair` ([conversations.go:60](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go:60)), which takes a write lock on the conversation row and contends with `Send` during idempotent reprovisioning.
   - `messages.id` has a global `UNIQUE` B-tree on random UUIDv4 ([001_foundation.sql:20](/home/chandra/Projects/campusly-messaging/migrations/001_foundation.sql:20)), adding random B-tree write amplification under F3/F5 load.

---

### Setup, Build & Test Coverage Gaps

1. **Unpinned PostgreSQL image tag**: [compose.yaml:10](/home/chandra/Projects/campusly-messaging/compose.yaml:10) uses `postgres:15-alpine` rather than pinning the tested digest (`sha256:5fe8ca7f...` recorded in [evidence/F0.md:3](/home/chandra/Projects/campusly-messaging/docs/engineering/evidence/F0.md:3)). Pinning it improves reproducibility for F3–F6.
2. **Host-coupled build pipeline**: [compose.yaml:2-5](/home/chandra/Projects/campusly-messaging/compose.yaml:2-5) builds from `.local/image`, expecting [prepare.sh](/home/chandra/Projects/campusly-messaging/scripts/prepare.sh) to have cross-compiled a host-arch Linux Go binary first. Running `docker compose up` directly fails without `make prepare`, and Go 1.25 isn't on default `PATH` in this workspace without the manual export in [README.md:11](/home/chandra/Projects/campusly-messaging/README.md:11). Also, deleting `.local/dev.env` without removing the `campusly-messaging-dev_data` volume breaks DB auth on the next `make up` (documented in README, easy to trip over).
3. **`make verify` omits Go unit tests and `go vet`**: [Makefile:11-12](/home/chandra/Projects/campusly-messaging/Makefile:11-12) runs only `prepare` and [verify.sh](/home/chandra/Projects/campusly-messaging/scripts/verify.sh) (smoke + Python integration tests). `go test ./...` and `go vet ./...` have to be remembered and invoked manually.
4. **Thin Go-level unit test coverage & targeted edge cases**:
   - Only `Verifier.Verify` is unit-tested ([identity_test.go](/home/chandra/Projects/campusly-messaging/internal/identity/identity_test.go)). `identity.Load`, `Claims.Allows`, `internal/httpapi`, `internal/storage`, and `migrations.Apply` (including concurrent migrator advisory locking and unsupported schema versions) have no Go unit tests.
   - In [api.go:138-154](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:138-154), unknown query params (e.g., `?cursor=5` instead of `?after=5`) and duplicate query params (`?after=0&after=bad`) are silently ignored.
   - Unknown paths and wrong HTTP methods fall back to `net/http.ServeMux` plain-text `404`/`405` rather than the OpenAPI JSON `{"error": ...}` contract ([openapi.yaml:93-100](/home/chandra/Projects/campusly-messaging/api/openapi.yaml:93-100)).
   - [integration.py](/home/chandra/Projects/campusly-messaging/tests/integration.py) does not yet cover concurrent reversed-order DM `Create`, `service` principals as members, same-subject/different-kind direct pairs (`human:a` + `agent:a`), `public/managed` join denial, payload size/NUL/blank-text bounds, or invalid JWTs through the HTTP boundary (currently only missing `Authorization` is tested over HTTP).
   - [devissuer/main.go:50-54](/home/chandra/Projects/campusly-messaging/cmd/devissuer/main.go:50-54) hardcodes `issuer`, `app`, `kid`, and `5m` TTL — adding optional flags will be needed for testing token expiry (F2) and key rotation/multi-app edge cases.

---

### Suggested Prioritized Next Steps

1. **Before or at the start of F1.1**: Fix the `Send` lock/membership check split in [messages.go:35-36](/home/chandra/Projects/campusly-messaging/internal/storage/messages.go:35-36) so concurrent removal + send cannot bypass membership under `READ COMMITTED`.
2. **Small hardening pass**: Check DB connectivity & schema version at startup in [main.go](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go), centralize the supported schema version constant, log sanitized error categories + request outcomes, `chmod 600 .local/dev.env` in [prepare.sh](/home/chandra/Projects/campusly-messaging/scripts/prepare.sh), pin the Postgres image digest in [compose.yaml](/home/chandra/Projects/campusly-messaging/compose.yaml), and wire `go test ./...` + `go vet ./...` into [Makefile](/home/chandra/Projects/campusly-messaging/Makefile).
3. **Plan into F1/F2 migrations**: Add `created_at` columns where needed and add the partial unpublished index on `outbox` before F2.1's dispatcher, plus CA certs in the container image before any TLS backend connection.

Let me know if you want to dive deeper into any specific area or kick off a targeted task (such as F1.1 or a pre-F1 hardening pass).

`go vet` and the identity test pass locally, and I've now read the full reading chain (constitution → decisions → contracts → roadmap → handoff → code/tests) plus all build, lab, SDK, and evidence files. Here's the review.

# Repository review: campusly-messaging @ 920bed7

## What this is

A standalone Go messaging engine with its own PostgreSQL database, deliberately severed from Campusly Core: it verifies short-lived Ed25519 credentials locally and owns conversations, membership, messages, and a pending outbox. F0 scope is exactly what the founding brief authorizes — provision DM/group, open-group join, idempotent ordered send, cursor history, outbox — and nothing more. No sockets, no dispatcher, no Core integration. The scope discipline is real: 37 tracked files, two dependencies ([go.mod](/home/chandra/Projects/campusly-messaging/go.mod)), and the working tree is clean.

## Setup and runtime topology

The startup path is coherent and matches the docs:

- `make up` → [prepare.sh](/home/chandra/Projects/campusly-messaging/scripts/prepare.sh) builds the devissuer and static server binary with `umask 077`, generates an Ed25519 keypair and random DB passwords into gitignored `.local/` (with `noclobber`, so an active key is never silently replaced), then [compose.yaml](/home/chandra/Projects/campusly-messaging/compose.yaml) brings up three services.
- Topology: `db` (postgres:15-alpine, no published host port, role created by [init-db.sh](/home/chandra/Projects/campusly-messaging/deployments/init-db.sh) with the DB owned by `messaging` and `CREATE` revoked from `PUBLIC`) → one-shot `migrate` (gated by `service_completed_successfully`) → `api` (gated on migration).
- The trust boundary is enforced by construction: the API container is `FROM scratch`, runs as uid 65532, and mounts only `public.json`. The private signing key never leaves the host — the server has no way to mint a user, exactly as decision 2 requires.
- The API binds `127.0.0.1:18094`; readiness checks the schema version ([api.go:37](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:37)).

One practical note: `go` isn't on PATH here; the README's cached-toolchain export works (I used it to run `go vet ./...` and `go test ./internal/identity` — both pass).

## Architecture

Layering is textbook and matches the constitution's layout rules:

- **[cmd/messaging](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go)** — config validation, bounded connection pool (16), graceful shutdown with an 8s drain, JSON slog. `devissuer` is correctly separated: it signs tokens locally and is never part of the server.
- **[internal/identity](/home/chandra/Projects/campusly-messaging/internal/identity/identity.go)** — offline verification: pinned keyring by `kid`, `typ messaging+jwt`, EdDSA-only, exact issuer, audience `campusly-messaging-v1`, required `iat`/`exp`, ≤10-minute lifetime, typed principal (`kind` ∈ human/agent/service), app claim. The test suite ([identity_test.go](/home/chandra/Projects/campusly-messaging/internal/identity/identity_test.go)) covers 15 accept/reject cases including algorithm-confusion (HS256 with the public key) and wrong-signature — this is RFC 8725 done properly.
- **[internal/httpapi](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go)** — four routes behind one `authorize` middleware: bearer parse → verify → exact scope match (with the provision scope additionally restricted to `service` kind) → UUID path validation → 5s bounded context → operation. Sender identity always comes from the verified credential; the body can't override it ([api.go:67](/home/chandra/Projects/campusly-messaging/internal/httpapi/api.go:67), plus a test asserting a `sender` field in the body is rejected). Request bodies are capped at 64 KiB with `DisallowUnknownFields`. Errors map cleanly: 400/401/403/404/409/503, with 404 hiding existence from non-members.
- **[internal/storage](/home/chandra/Projects/campusly-messaging/internal/storage/conversations.go)** — the real enforcement point. Everything is keyed `(app, …)`, so app isolation is structural (composite PKs + `WHERE app=$1` everywhere), and the colliding-ID integration test proves a same-ID row in another app grants nothing.
- **Consistency core** ([messages.go](/home/chandra/Projects/campusly-messaging/internal/storage/messages.go)): send takes `FOR UPDATE` on the conversation row, checks membership in the same transaction, resolves the replay by `(sender, client_key)`, inserts at `last_seq+1`, writes the outbox event, commits once. Identical-text replay returns the canonical response; changed text is 409. The outbox-rejection test then retry (seq 1 after rollback, survives restart) is a genuine durability demonstration, not a mock.
- **Schema** ([001_foundation.sql](/home/chandra/Projects/campusly-messaging/migrations/001_foundation.sql)) — plain, reviewable SQL with defense in depth: `UNIQUE(app, direct_pair)` makes a DM canonical in either provision order, and a CHECK constraint re-enforces direct ⇒ private+managed even if application validation regressed. Direct-pair conflict is resolved via a `DO UPDATE … RETURNING` trick; groups get a fresh ID every time (NULLs are distinct in Postgres), matching the contract's warning about uncertain group creation. Migration is transactional under an advisory lock with idempotent re-run.
- **SDK/tests** — the Python client refuses redirects, distinguishes network errors from API errors, and makes no implicit retries; `verify.sh` allocates a random-named Compose project and `integration.py` refuses to run unless the project name matches `msg-f0-<hex16>`, so fault injection physically cannot touch the dev instance.

## Consistency between docs and code

I checked the claims that most often drift, and they hold:

- Every query is app-scoped; membership is re-checked on every read and send.
- [openapi.yaml](/home/chandra/Projects/campusly-messaging/api/openapi.yaml) matches the implementation, including `security: []` on `/healthz`, `/readyz`, `/metrics` and the error-code inventory.
- The evidence record pins revision 9a6b8c0; I confirmed with `git diff --stat 9a6b8c0..HEAD` that the three later commits are docs/README/.gitignore only, so the recorded verification still describes the current implementation code.
- The handoff's git orientation, roadmap table, report's mermaid diagram, and actual Compose/Go structure all agree. The blogs correctly frame the commit-boundary thesis and label the latency question as unproven.

## Observations and small findings

None of these are defects in the F0 gate; most are already tracked in the handoff's risk list.

1. **Hot-room serialization is real and by design.** Every send takes the conversation row lock *before* the replay lookup, so the 16-retry concurrency test is deterministic — but a busy room serializes entirely. Decision 3 explicitly defers this until lock-wait measurement; F3 instrumentation should target it first.
2. **No storage-level Go tests.** `go test ./...` covers only identity; all DB guarantees live in the Python integration suite, which needs Docker. That's consistent with the constitution ("disposable PostgreSQL for database guarantees"), but it means the fastest feedback loop for storage changes is `make verify`.
3. **The `role` column exists but is inert** (default `member`, no management endpoint). Expected for F0, and F1.1's brief already specifies the migration path — just be aware the schema is slightly ahead of the API.
4. **Cosmetic:** the port-parse in [main.go:56](/home/chandra/Projects/campusly-messaging/cmd/messaging/main.go:56) uses a second error variable (`e`) awkwardly; and `identity.Load` accepts any non-empty issuer string while `app` gets the strict regex. Neither has any effect today.
5. **No iat/exp clock leeway.** Fine for a single-host lab; if issuer and verifier ever run on different clocks, token acceptance will become skew-sensitive. Worth a line in the contract before F2's socket handshake, where expiry is load-bearing.
6. **Retention is unbounded** for messages and outbox — documented, and it's the right thing to leave out of F0, but it's the first operational risk if this ever runs longer than a lab.

## Verdict

The setup and architecture are sound and unusually disciplined for the repo's size: the founding decisions are visible in the code rather than just in prose (pinned verifier, typed principals, canonical DM pair, one-transaction commit boundary, app-scoped isolation), the verification record is reproducible and revision-pinned, and the docs/code drift I went looking for isn't there. The repo is in good shape to start F1.1 whenever the owner authorizes it — the handoff even ships the exact agent prompt for it.

I made no edits; this was read-only, plus the two read-only checks (`go vet`, identity test). I did not run `make verify` since it needs Docker fault injection — the recorded evidence covers it.
