# Roadmap and task briefs

F0 is the authorized bootstrap. Subsequent milestones are proposals until selected by the owner. Through `f6-verified`, the standalone engine (`F0`–`F3.2`) and final report (`F6`) are complete and merged on `main`. On 14 December 2026, the owner elected to defer `F4` and `F5` until after Campusly adoption and advance along the product-integration track (`F7.1 → F7.2 → F8`), returning to `F4`/`F5` afterward against the preserved `f3.2-verified` baseline. Follow [AGENTS.md](../../AGENTS.md) for branch/worktree isolation, pre-design architecture consultancy, multi-model orchestration and cross-family review. Each milestone exit requires clean verification (`make check` and `make verify`), a scoped commit, SHA-pinned evidence with exact positive/negative test commands, changed contracts/diagrams, a living report revision, a story-driven teaching chapter under `docs/learning/` (plus blog updates where specified), remaining risks, the next task ID and an immutable annotated local tag (`<milestone>-verified`) on the verified baseline plus evidence and handoff commit. Record owner acceptance separately. All experiments require a frozen protocol. Keep historical Core read-only.

| ID and dependency | Deliverable and boundary | Acceptance and evidence | Report and writing |
| --- | --- | --- | --- |
| F0 • founding brief | Local Go, verification keys, DM/group provisioning, membership, ordered send/history and pending outbox. Core adapter and live delivery deferred. | Reproduce fresh DB, denials, concurrent replay, rollback, restart and cross-app isolation. See F0 handoff. | Architecture, consistency, first functional observations, gateway and retry blog drafts. |
| F1 • F0 reviewed | Close group lifecycle. F1.1 handles revocation and roles. F1.2 adds invitations, public discovery and idempotent group provisioning. No public history or Core role checks. | Concurrent remove/send/history, last-manager policy, closed DMs, cross-app denials, historical-data migration; repeat provision with conflict detection. | Revocation ordering, admission criteria, privacy trade-offs; blog on the last authorized write. |
| F2 • F1 membership boundaries verified | Worker, Redis hints, authenticated WebSockets and history catch-up. Start with one broker subscription per authorized socket. | Two identities and a revoked member, duplicate publish, expiry, client stall, restart, full-body sync and shutdown. Record distinct commit/publish/hint/body events. No optimization study. | Event distribution, live-auth diagram, blog on gaps after reconnect. |
| F3 • F2 parity checks pass | Go load generator, instrumentation and Python analysis; a small approved A2 baseline. Preserve every pilot. | Check expected fanout against canonical history, validate percentiles on a hand-computable fixture, demonstrate generator headroom. Freeze manifest before collecting raw trials; regenerate a figure and table independently. | Method, baseline and uncertainty, blog on notification vs body latency. |
| F3.2 • F3.1 accepted | Qualify a disposable distributed lab and freeze a reproducible A2 baseline. Keep one API, worker, edge, PostgreSQL and Redis. **Owner-accepted (7 December 2026):** five-guest Freestyle Free lab, owner-approved frozen `200 readers × 5 sends/s` manifest, and 10 accepted trials in 5 paired C/D blocks (`cells/cell-{C,D}` `accepted: true`, `5/5` each under `--require-approved`). | Compare hot-room and balanced-room feasibility. Complete: `600,000/600,000` Cell C and `75,000/75,000` Cell D measure bodies, `5/5` paired `C > D` at every percentile, all 3 interrupted attempts preserved, both sensitivity checks invariant, clean-tree `make check`/`make verify` and independent cross-family audits `PASS` at `1ddebb6`, locally merged to `main` and tagged `f3.2-verified` (no push). F6 proceeds next in a dedicated session; F4/F5 deferred. | Distributed timing, qualification, room fanout, stock Go pool churn, and an executable F4 bottleneck-migration prediction. |
| F4 • deferred until after F7–F8 (separately authorized) | Room-level subscription aggregation (`A3`) behind a same-binary switch, plus separate DB connection-pool study (`MaxIdleConns = MaxOpenConns`). Preserve per-hint and history authorization, queues, and durable writes. | Rerun matched A2 and A3 within both frozen F3.2 cells (`bfd1ea3` / `f3.2-verified` control) under matched allocations and trial seeds. Verify concurrent join, final unsubscribe, revocation, bounded fanout and recovery. Preserve regressions. | Broker frames, edge cost, database contention, complete-body latency, and paired trial deltas. |
| F5 • deferred until after F7–F8 (separately authorized) | Fixed replica/fault experiments with one shared messaging DB and broker. | Compare one, two and four replicas under equal budgets and under additional resources. Measure recovery and correctness across the deferred fault matrix below. | Failure isolation and horizontal scale. |
| F6 • owner-accepted (`f6-verified`) | Freeze defensible claims, references, reproduction appendix and NUIST coursework submission pack from audited F0–F3.2 evidence. No new engine features. Locally merged to `main` at `58a2ccc` and tagged `f6-verified` (14 December 2026; no push). | Verified `218/218` `verify_report.py`, `64/64` `verify_static.py`, `make check`, `make verify` (`67/67`), and dual cross-family audits `PASS`. Owner handles external submission and teach-back separately. | Final submission pack (`docs/reports/submission/`), supervisor walkthrough, and F6 handoff/evidence. |
| F7.1 • locally verified at `56e13dc` & owner-accepted (15 December 2026; next `F7.2` under separate authorization) | Engine readiness for production clients (Schema v5, standalone inside `campusly-messaging`, generic contract; pre-launch greenfield HTTP shapes allowed where cleaner): exact-origin HTTP CORS (`CORS_ALLOWED_ORIGINS` sharing the edge validator), message `created_at` (backfilled from `outbox.created_at`), validated same-room `reply_to`, validated same-room `mentions`, optional bounded JSON `metadata` (plain `text` fallback; no binary/image attachments), sender-only self-recall tombstone (`redacted_at`, **30 s** server-side window, contiguous `seq`, `send_hash` idempotency, and live `message.redacted.v1` hint via outbox→Redis→edge), clean backward/tail history (`before` / latest page + `last_seq`), per-member `read_seq` mark-read (initialized to room `last_seq` on join/add, auto-advanced on `Send`, lock-free of `conversations FOR UPDATE` on standalone mark-read) + caller inbox listing (`GET /v1/conversations` with `last_seq`, `read_seq`, `unread_count`, `last_message` preview, and `peer` on `direct` rows), member listing (`GET .../members`), service add-member (`POST .../members/add` superseding pending invitations), and **group deletion by a leader** (`manager` or app-scoped `service`; replaces archive). | Pre-design architecture consultancy; real-PostgreSQL fresh + v4→v5 upgrade tests (including `messages.created_at` backfill); CORS allow/deny/preflight & error-header tests; concurrent delete/redact/add-member/send barrier races; 30 s recall window, `send_hash` retry, live `message.redacted.v1` hint & cursor contiguity over tombstones; inbox unread/preview (including redacted `last_message`, `peer` on DMs, and `read_seq = last_seq` on join/add) & leader group-deletion denials/edge termination; Python SDK + unit/integration suites; cross-family review; clean-tree `make check` + `make verify` passed locally at `56e13dc` (242 top-level Go tests + proxy 10, 107 SDK, 178 analysis/telemetry tests, 4 smoke checks, 94/94 integration tests in `381.611s`; [check](evidence/check-56e13dc.txt) and [integration](evidence/integration-56e13dc.txt) excerpts); owner-accepted on 15 December 2026; teach-back and any remote push remain separate and pending (no push authorized). Next `F7.2` requires `f7.1-verified` and separate Core/H5 authorization. | Schema v5 ADR, updated OpenAPI/protocol, updated [living report](../reports/standalone-messaging.md), Chapter 7 teaching pack (field guide indexed), [F7.1 handoff](../handoff/F7.1.md) and [evidence](evidence/F7.1.md). |
| F7.2a • `f7.1-verified` & owner-authorized (15 December 2026; kickoff frozen) | Generic client & operational readiness inside `campusly-messaging`: shared `/v1` v5 compatibility fixtures (`tests/fixtures/v1/`) verified by Python & TypeScript SDKs, zero-dependency dual ESM/CJS TypeScript SDK (`@campusly/messaging-sdk` consumed via SHA-pinned `npm` git dep, pure-ES2019 core + `/web` adapters + `uni-app` V8-safe transport interfaces, monotonic `<10m` token manager with Core-outage degraded continuity, durable per-conversation cursors, async `RoomSyncer` with cold-reload redaction healing, monotonic `ReadSeqSyncer`), role-prefixed `compose.yaml` DB pool passthroughs, and generic `deployments/production/` config setting `DB_MAX_IDLE_CONNS = DB_MAX_OPEN_CONNS` + canonical `https://` origin allowlists (preserving F3.2/F4 binary and cluster defaults). | Pre-design consultancy frozen in [typescript-sdk.md](../decisions/typescript-sdk.md) and [F7.2a-kickoff.md](../handoff/F7.2a-kickoff.md). Confirm shared fixture parity across all 20 `/v1` ops, `node:vm` Android V8 guardrail proof, `npm pack` dual ESM/CJS consumer check, production pool/origin static checks, and live Compose CORS + WS Origin + `4401` renewal verification inside `make check` / `make verify`. No edits to `CAMS`/`cams-h5`. | TypeScript SDK ADR, integration & compatibility guide (including F7.2b Core/H5 boundary), living report revision, Chapter 8 teaching pack, evidence, F7.2a handoff, and `f7.2a-verified`. |
| F7.2b • `f7.2a-verified` and explicit Core/H5 write approval | Separately authorized Campusly Core (`CAMS`, branching from `staging`) and H5 (`cams-h5`, branching from `feat/chat-assistant-ux`) integration: Ed25519 `human` + `service` token issuance via `cryptography` (`agent` issuance deferred to F8), Core-routed group deletion (withholding `conversations:delete`, `provision`, `members:write` from `human` tokens), group/space registry, revocable shareable invite links via `members/add`, principal directory, and H5 chat UI wiring (keeping non-engine assistant/dummy parts untouched with `TODO` markers). No automatic migration of abandoned historical chat branches. | Confirm subject mapping (`User.id` UUID4), `uni.request`/`uni.connectSocket`/`uni.getStorageSync` adapters, H5 renewal/cursor/unread isolation, real browser CORS + Android `app-plus` no-Origin behavior, and active messaging continuity through Core issuer downtime. | Core/H5 integration handoff and verification evidence. |
| F8 • `f7.1-verified` and approved durable-event policy | Durable acknowledged event consumption (Schema v6) and Python consumer/agent client, serving both `campusly-ai-engine` (AI runtime stays in its own repository) and Core's offline push-notification worker (DMs, replies, mentions). | Crash before/after ack, deduplication, lease/visibility timeout and fencing, poison quarantine, retention/cursor-expiry policy, membership re-check & removal on replay, distinct machine attribution, and service delegation denial. | Event-consumer ADR and guarantees; blog on the difference between hint and task; teaching pack and `f8-verified`. |

## F1.1 — next executable brief

Read AGENTS.md and F0 handoff first. Design the migration from existing role=member rows. Define who can bootstrap a manager and who can remove whom. Start with app-scoped provisioner management; document the last-manager rule before adding member-admin powers. Add group-only leave and authorized removal, with current membership checked under the same serialization order as send. Decide and document the visibility boundary of a read already in flight. Preserve fixed DMs. Keep join semantics and history cursor behavior explicit, including possible immediate rejoin of an open group. Do not imply a ban. Test a real DB race with an ordering barrier, same-subject/different-kind and cross-app denials, removal followed by retry, and migration of existing F0 rows. Update OpenAPI, SDK, report, membership ADR and evidence. Stop after F1.1.

## F2.1 — reliable handoff from commit to live transport

After authorization and verified F1 boundaries, pick one unpublished event, publish a metadata-only scoped hint, then mark success. Specify lock/lease behavior and order under retries before implementing the worker. Bound retry and expose backlog/age. First test broker offline during a commit, crash after publish, repeated event IDs and zero subscribers. F2.2 adds socket readiness, bounded queues, closure on expiry, reauthorization and history recovery. An artificial consumer is sufficient. No LLM or benchmark in F2.

## F3.1 — report-critical instrumentation

Before collecting timings, produce a parity table for the exact operations being compared. Identify any extra fetches. Use a single monotonic client clock and save a record per scheduled write and expected recipient. Check a synthetic fixture where a hint precedes the HTTP ACK and another where a fetch is missing. Then pilot one cell. Log generator lag, DB waits and client CPU. Revise sample sizes before freezing if p99 would be meaningless. The manifest must pin revision, resources, seeds and analysis. Stop if fewer than the required checks pass. Preserve incomplete evidence.

## F7.1 — locally verified at `56e13dc` & owner-accepted (next `F7.2` under separate authorization)

**Status (15 December 2026):** IMPLEMENTED, TESTED, VERIFIED locally at `56e13dc` on `f7.1/engine-readiness`, and OWNER-ACCEPTED on 15 December 2026; raw gates in [F7.1 evidence](evidence/F7.1.md) and exit handoff in [F7.1.md](../handoff/F7.1.md). No merge or tag SHA beyond `56e13dc`/`133b409` is claimed here; teach-back and any remote push remain separate and pending (no push authorized). Next is `F7.2`, under separate authorization only. The historical brief below is preserved unchanged.

Read `AGENTS.md`, `docs/handoff/F6.md`, `docs/handoff/F7.1-kickoff.md`, `docs/contracts/protocol.md`, and `api/openapi.yaml` first. Keep Messaging strictly generic: no Campusly product concepts, no binary/image attachment storage (attachments belong in external cloud object storage later).

**Owner-locked F7.1 policies (14 December 2026):**
- **Pre-launch clean HTTP/API contract:** The messaging engine has not been shipped externally yet, so choose the cleanest HTTP/API shapes (for example, default omitted-param latest/tail history and cleanest `reply_to` representation) without legacy backward-compatibility hacks, updating internal Go tests and the Python SDK in F7.1. Migrations remain strictly append-only (`005_<name>.sql`; never edit `001`–`004`), with real-PostgreSQL fresh and v4→v5 upgrade verification preserved.
- **Message recall/redaction (`redacted_at`) + live `message.redacted.v1`:** **Sender self-recall only** (no manager or service moderation redaction), strictly bounded to a **30-second server-side window** from canonical `messages.created_at` (evaluated via PostgreSQL `statement_timestamp()` under `conversations ... FOR UPDATE`). Redaction clears `body` (and `metadata`/`mentions`) into a tombstone while keeping `seq` contiguous so client cursors never break, uses a canonical `send_hash` so post-recall retries of `POST /messages` still distinguish `200` from `409 key_conflict`, and emits a live `message.redacted.v1` hint through `outbox` → Redis → `messaging edge` (expanding the `004` `event_type` check and `broker.Hint` decoder; live clients handle `message.redacted.v1` even when `hint.seq <= cursor`).
- **Group deletion by a leader (replaces archive):** Drop `POST .../archive` completely. Add group-only deletion authorized for a current group `manager` (leader) or an app-scoped `service` principal (never on `direct` conversations; uniform `404 unavailable` for unauthorized/missing/direct callers).
- **Initial `read_seq` on join/add:** Initialize `members.read_seq = conversations.last_seq` when a member is admitted to an existing group (`POST /join`, `acceptInvitation`, `POST .../members/add`) so prior room history stays readable without inflating `unread_count`. `Send` auto-advances the sender's `read_seq` under the room lock; standalone `MarkRead` updates only the `members` row without taking `conversations ... FOR UPDATE`.

Before freezing Schema v5 (`005_<name>.sql`) and API shapes, run pre-design architecture consultancy on the exact agenda in `docs/handoff/F7.1-kickoff.md`: (1) additive message columns (`created_at` backfilled from `outbox.created_at`, validated same-room `reply_to` — evaluating composite FK `reply_to_seq` vs. UUID — validated same-room `mentions`, bounded `jsonb` `metadata` with required plain `text` fallback, `send_hash`, and `redacted_at` tombstone); (2) exact recall edge cases and live `message.redacted.v1` hint/SDK sync rules; (3) clean backward/tail history pagination (`after`, `before`, default latest page + `last_seq`), `read_seq` cursor mechanics, and caller inbox listing (`GET /v1/conversations` backed by `conversations.last_activity_at` and a `members (app, principal, conversation)` index, returning `last_seq`, `read_seq`, `unread_count`, `last_message` preview honoring tombstones, and `peer` derived from `direct_pair` on `kind="direct"` rows); (4) `GET /v1/conversations/{id}/members`, `POST /v1/conversations/{id}/members/add` (service-only, preserving `conversations -> members -> invitations` lock order and superseding pending invitations), and leader group deletion (hard delete vs. soft delete, exact route/scope, cascade/cleanup, and active WebSocket termination); and (5) exact-origin HTTP CORS (`CORS_ALLOWED_ORIGINS` sharing `canonicalOrigin`/`ParseAllowedOrigins` with `messaging edge`, handling `OPTIONS` preflight before routing/`405`, failing closed with `403`, emitting CORS headers on `4xx`/`5xx` for allowed origins, plus Compose env pass-through). Implement via isolated worktrees, verify fresh and v4→v5 PostgreSQL upgrades, barrier race tests, CORS negative/preflight tests, Python SDK parity, cross-family review, `make check`, and `make verify`. Update OpenAPI, protocol, ADR, living report, Chapter 7 teaching pack, evidence, and handoff, then tag `f7.1-verified`. Stop after F7.1.

## F7.2a & F7.2b — TypeScript SDK readiness and Campusly Core/H5 integration

- **F7.2a (owner-authorized 15 December 2026; design frozen in [typescript-sdk.md](../decisions/typescript-sdk.md) and [F7.2a-kickoff.md](../handoff/F7.2a-kickoff.md)):** Strictly inside `campusly-messaging` (no edits to Core/H5). Ship shared `/v1` cross-language compatibility fixtures (`tests/fixtures/v1/`) covering all 20 OpenAPI v5 operations, a zero-runtime-dependency dual ESM/CJS TypeScript SDK (`@campusly/messaging-sdk`, consumed via SHA-pinned `npm` git dependency, pure-ES2019 core + `/web` adapters + `uni-app` V8-safe transport interfaces, monotonic `<10m` token manager with Core-outage degraded continuity, durable per-conversation cursors, async `RoomSyncer` with cold-reload redaction healing, monotonic `ReadSeqSyncer`, and explicit idempotency keys without implicit uncertain retries), role-prefixed `compose.yaml` DB pool passthroughs, and generic `deployments/production/` config setting `DB_MAX_IDLE_CONNS = DB_MAX_OPEN_CONNS` + canonical `https://` origin allowlists (keeping Go binary defaults and `deployments/cluster/` untouched). Never embed a service provisioner secret in H5.
- **F7.2b (separately authorized after `f7.2a-verified`):** Branch/worktree from `CAMS` (`staging`) and `cams-h5` (`feat/chat-assistant-ux`). Wire Ed25519 `human` + `service` token issuance via `cryptography` (`agent` issuance deferred to F8), Core-routed group deletion (withholding `conversations:delete`, `provision`, and `members:write` from `human` JWTs), group/space registry, revocable shareable invite links backed by `members/add`, principal directory, and H5 chat UI wiring (keeping non-engine assistant/dummy sections unchanged with `TODO` notes).

## F8 — durable event consumption (Schema v6)

Requires `f7.1-verified` and an approved durable-event policy (may overlap with F7.2 once F7.1 is frozen). Design Schema v6 (`006_<name>.sql`) through pre-design architecture consultancy before coding: registered durable consumer subscriptions, PostgreSQL-backed batch leasing (`FOR UPDATE SKIP LOCKED` + fencing token + visibility timeout), contiguous acknowledgement cursors, bounded backoff redelivery, poison quarantine, lag metrics, retention/cursor-expiry semantics, and membership re-authorization on every replay (including post-removal denial). Ensure the generic subscription contract cleanly serves both `campusly-ai-engine` (per-agent isolation across many groups without fragile polling storms) and Core's offline push-notification worker (DMs, replies, `@mentions`). Ship a tested Python durable-consumer client, real-PostgreSQL crash/replay/removal/upgrade tests, cross-family review, ADR, blog, teaching pack, evidence, handoff, and `f8-verified`.

## Research sequence

F3.2 (`f3.2-verified`, execution SHA `bfd1ea3`) established the owner-accepted
distributed A2 baseline, and F6 (`f6-verified`, `58a2ccc`) froze the standalone
coursework report and submission pack. On 14 December 2026, the owner elected
to pause the benchmark track and execute the product-integration sequence
(`F7.1 → F7.2 → F8`) so Campusly can adopt the messaging engine first. After
`F7`–`F8` (and under separate authorization), `F4` will resume matched `A2` vs
`A3` and connection-pool experiments against the preserved `f3.2-verified`
baseline, followed by `F5` and the deferred research studies below.

## Deferred research

### Authorization consistency and cost

Study the cost of per-hint membership validation and compare against
independently scheduled periodic revalidation, event-driven invalidation,
and a hybrid that reconciles events periodically. Explore batched checks,
revocation-aware caching and history-fetch coalescing separately.

| Variant | Redis subscription | Edge authorization |
| --- | --- | --- |
| A2 | Per socket | Per hint |
| A3 | Per active room per replica | Per hint |
| A2-P | Per socket | Periodic |
| A3-P | Per active room per replica | Periodic |

Measure complete-body performance, revocation latency, and stale-notification
exposure. Schedule periodic checks independently during continuous traffic.
An event-driven design must account for missing or delayed invalidations,
process failure, and leave/rejoin races. Retain transactional write
authorization and authorized history reads unless a separately authorized
study deliberately changes those guarantees.

### Database connection-pool churn

The F3.2 candidate baseline found that stock Go `database/sql` settings
(`MaxIdleConns=4` against `MaxOpenConns=16` on the API and `12` on the
edge) force roughly `62–76` idle connection closes and PostgreSQL backend
re-forks per second, with `20.6–39.9 s/s` of pool wait in the hot cell and
kernel `system` CPU above `user` CPU. This is a client-policy mechanism,
distinct from the F4 aggregation question. A separately authorized study
should vary `MaxIdleConns`, `MaxOpenConns`, `ConnMaxIdleTime` and
`ConnMaxLifetime` one factor at a time under matched A2 trials, and may
compare direct pooling against an external pooler. Report SQL execution,
backend churn, kernel CPU, pool wait and complete-body latency together,
and preserve regressions. Do not fold pool tuning into F4's A2/A3
contrast, and do not claim a pool result before that study exists.

### Horizontal scale and recovery

Compare one, two, and four replicas at equal total resources and with added
resources in separate comparisons. Inject independently controlled edge and
worker losses, issuer outages, Redis loss, database loss, and reconnection
storms. Reconcile acknowledged writes, restored history and authorized
delivery across recovery, and measure recovery latency.

### Network sensitivity and resource allocation

Vary network latency, jitter, loss and backpressure under controlled
conditions. Study fixed-budget CPU and memory allocations, workload-aware
placement, adaptive replica scaling, queue-driven scheduling and bottleneck
detection and migration. Treat database replication and sharding as separate
extensions with their own correctness and cost baselines.

### Academic research

Preserve the manifests, negative results, workloads and raw artifacts.
Potential questions include where broker savings stop translating to client
latency, how revocation guarantees constrain fanout designs, and when a fixed
resource budget favors horizontal scale. A literature review, appropriate
baselines and sufficient evidence are prerequisites for claims of novelty or
publishability.

## Historical December decision points (Beijing time)

Dec 4: review the F0 demonstration, template and historical report. Dec 5: decide whether a bounded new study is feasible. Prioritize verified authorization and one equivalent end-to-end operation. Do not depend on F4, F5, production integration or AI for the course deadline. By Dec 6: freeze usable evidence. If real-time parity or repeated trials are missing, present standalone F0 as an engineering extension and use the audited historical comparison for measured findings, clearly labeled. Dec 7: reserve for source/figure verification, template transfer, PDF and print preparation, owner teach-back. Dec 8: owner handles PDF and printed submission. Dec 9, 16:10–16:40: owner walks Professor Xingpo Ma through one finding, one alternative explanation, one failure case and the next experiment. These are planning targets.
