# F8 kickoff brief • durable member-scoped event consumption (Schema v6)

> **SUPERSEDED BY EXIT HANDOFF (22 December 2026):** Implementation and local verification are complete at `cd74a36` (`cd74a3656c672a5a7804318d7d84eb5a175f2a83`) — see [F8 exit handoff](F8.md) and [F8 verification evidence](../engineering/evidence/F8.md). Owner acceptance, teach-back, and any remote push/PR/publish remain separate and pending. The historical kickoff brief below is preserved unchanged.

**Historical kickoff status:** `PROPOSED` -> `IMPLEMENTATION STARTING`.
**Branch:** `f8/durable-event-consumption` branched from `main` at `4079722` (`f7.2b-verified` baseline + doc updates).
**Authoritative design:** [durable-consumers.md](../decisions/durable-consumers.md).

## 1. Locked owner scope (22 December 2026)

1. **Standalone inside `campusly-messaging`:** Schema v6 (`006_durable_consumers.sql`), Go durable-consumer HTTP API + label-free metrics + retention sweep (`worker` + `messaging sweep` CLI), OpenAPI & protocol docs, zero-dependency sync Python durable consumer SDK + `pyproject.toml`, real-PostgreSQL fresh + v5→v6 upgrade + crash/replay/FIFO/revocation/expiry tests, ADR, living report, Chapter 10, SHA-pinned evidence, exit handoff, and local annotated tag `f8-verified` (no push). No edits to `CAMS`, `campusly-ai-engine`, or `cams-h5`.
2. **Member-scoped `agent` subscriptions only in F8:** One multi-room subscription per `agent` principal (`UNIQUE (app, principal) WHERE scope_kind = 'member'`), re-checking membership + `joined_seq` on every lease/replay. App-scoped `service` intake and Core's offline push worker are deferred to `F8b`/`F9`, while `scope_kind` (`'member' | 'app'`) and partial unique index `UNIQUE (app, name) WHERE scope_kind = 'app'` are included in Schema v6 now. Enforce service delegation denial (`service` and `human` tokens always receive `403 scope_denied` on `/v1/subscriptions*`; no `principal` override accepted).
3. **Option A — Durable routing envelope + live hydration:** `durable_events` + `durable_event_targets` store routing headers only (no plaintext body/metadata); `consumer_deliveries` copies immutable routing headers at materialization; `Lease` joins live `messages` and honors tombstones (zero leak of redacted fields) and post-removal/post-delete access denial.
4. **Two-stage sequencer + lazy sparse-room materialization + per-conversation FIFO:** Hot room writes append `durable_events` with `event_seq = NULL` (no global write lock, no FK to `conversations`/`messages`/`app_event_streams`). `SequenceDurableEvents` assigns contiguous `event_seq` under `app_event_streams FOR UPDATE` in separate `READ COMMITTED` statements. `Lease` materializes via indexed `members_principal_inbox` + `durable_event_targets` (`UNION ALL`), enforces strict per-conversation FIFO (partial unique index `WHERE state = 'leased'`; backed-off heads block later events in that room only), supports `lease`, batch `ack` (with `already_acked` via `acked_lease_token`), `nack` (`retry` or `quarantine`, no double-increment), `extend`, quarantine list + `requeue` (resets `attempt_count = 0`, `requeued_from_terminal = true`, no `ack_seq` rewind), and `reset`.
5. **Retention, fail-closed cursor expiry, and join floor:** Default 7-day configurable event and terminal-delivery retention via contiguous prefix sweep (`worker` loop + `messaging sweep` CLI), never trimming based on Redis hints; `messages` remains unbounded. `scan_seq < trim_seq` fails closed with `410 {"error":"cursor_expired"}` (status watermarks on `GET /v1/subscriptions/{sub_id}`). `members.joined_seq` backfilled to `0` for existing v5 rows, set to `conversations.last_seq` on new joins/adds/accepts; content events require `e.seq > m.joined_seq`; lifecycle events under `join_floor` require `e.event_seq > created_head_seq`.
6. **Event types & SDKs:** `message.created.v1`, `message.redacted.v1`, `conversation.deleted.v1`, `member.added.v1`, `member.removed.v1`. Zero-dep sync Python SDK (`sdk/python/messaging.py` + `sdk/python/pyproject.toml`). `sdk/ts` untouched except `SCHEMA_VERSION = 6` (+ rebuilt `dist/`) and fixture-runner compatibility updates.

## 2. Workstream breakdown and file ownership

- **WS1 — Schema v6 + Storage Core + Deterministic Barrier Tests (Gemini Neon / Helium):**
  - `migrations/006_durable_consumers.sql`, `migrations/migrate.go`, `migrations/migrate_test.go`
  - `internal/storage/conversations.go`, `internal/storage/members.go`, `internal/storage/invitations.go`, `internal/storage/messages.go` (emit `durable_events` + `durable_event_targets` + `joined_seq`)
  - `internal/storage/consumers.go`, `internal/storage/consumers_test.go` (sequencer, subscriptions, materialize, lease/hydrate/reclaim, ack, nack, extend, quarantine/requeue, reset, retention sweeps, stats, deterministic barrier race tests)
- **WS2 — HTTP API, Label-Free Metrics, Retention Worker/CLI, OpenAPI & Protocol (after WS1 interfaces freeze; DeepSeek 1214 Max in isolated worktree + Gemini review):**
  - `internal/httpapi/api.go`, `internal/httpapi/consumers.go`, `internal/httpapi/api_test.go`, `internal/httpapi/consumers_test.go`
  - `internal/outbox/worker.go` (or retention runner wired into `cmd/messaging/main.go`, `cmd/messaging/main_test.go`, `compose.yaml`)
  - `api/openapi.yaml`, `docs/contracts/protocol.md`, `docs/contracts/integration-guide.md`
- **WS3 — Python Durable Consumer SDK, `pyproject.toml`, Shared v6 Fixtures & `sdk/ts` Bump (DeepSeek 1214 Max in isolated worktree + Gemini review):**
  - `sdk/python/messaging.py`, `sdk/python/pyproject.toml`
  - `tests/test_sdk.py`, `tests/test_sdk_fixtures.py`, `tests/fixtures/v1/*`
  - `sdk/ts/src/index.ts`, `sdk/ts/dist/*`, `sdk/ts/test/fixtures.test.mjs`, `sdk/ts/test/live_verify.mjs`
- **WS4 — Real-PostgreSQL Integration Suite Expansion (`tests/integration.py`) + Full Verification (Neon + DeepSeek 1214 Max):**
  - Fresh Schema v6 + populated v5→v6 real-Postgres upgrade test
  - Crash before/after ack, dedupe, visibility timeout/reclaim, lease fencing, poison quarantine + requeue, 7-day retention sweep + `410 cursor_expired` + reset, live membership revocation + `joined_seq` floor + group delete + redaction tombstone hydration, distinct agent attribution, and service/human delegation denial.
- **WS5 — Living Report, Chapter 10 Teaching Pack, Evidence & Exit Handoff (DeepSeek 1214 Max draft + Neon/Helium rigor audit):**
  - `docs/engineering/roadmap.md`, `docs/reports/standalone-messaging.md`, `docs/learning/10-durable-event-consumption.md`, `docs/learning/field-guide.md`, `docs/engineering/evidence/F8.md` (+ raw check/integration outputs), `docs/handoff/F8.md`, `README.md`.

## 3. Acceptance gates

- Clean-tree `make check` and `make verify` exit `0` at pinned verification SHA.
- Cross-family review `PASS` on every substantive code, test, contract, and documentation slice.
- Local merge to `main` and immutable annotated tag `f8-verified` (no remote push).
