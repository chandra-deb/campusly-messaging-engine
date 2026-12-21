# Reading the field guide

This guide is the entry point to the story-driven engineering chapters for the standalone messaging engine. Each chapter follows the same shape: a concrete failure, the boundary that prevents it, the exact invariants, verified `file:line` code tours, diagrams, local fault drills, and a supervisor walkthrough. Read the chapter that matches the milestone you are reviewing; the earlier chapters are prerequisites for the later ones.

## Chapter Index

- **Chapter 0: Foundation** — [this guide](#chapter-0-foundation)
- **Chapter 1: Group Lifecycle, Revocation & Lock Ordering** — [01-group-lifecycle-and-revocation.md](01-group-lifecycle-and-revocation.md)
- **Chapter 2: Invitations, Discovery & Idempotent Provisioning** — [02-invitations-discovery-and-idempotent-provisioning.md](02-invitations-discovery-and-idempotent-provisioning.md)
- **Chapter 3: Outbox Worker, Leases & Redis Hints** — [03-outbox-worker-and-redis-hints.md](03-outbox-worker-and-redis-hints.md)
- **Chapter 4: Live Transport, WebSocket Edge & Reconnect** — [04-live-transport-and-websocket-edge.md](04-live-transport-and-websocket-edge.md)
- **Chapter 5: Measuring the Last Mile** — [05-measuring-the-last-mile.md](05-measuring-the-last-mile.md)

- **Chapter 6: One Clock, Many Machines** — [06-one-clock-many-machines.md](06-one-clock-many-machines.md)
- **Chapter 7: Engine Readiness, Schema v5 & The Clean Pre-Launch Contract** — [07-engine-readiness-and-schema-v5.md](07-engine-readiness-and-schema-v5.md)
- **Chapter 8: Beneath The Browser — TypeScript SDK, Hostile Runtime & Cross-Language Boundaries** — [08-typescript-sdk-and-client-boundaries.md](08-typescript-sdk-and-client-boundaries.md)
- **Chapter 9: Five Ways A Product Adapter Breaks A Generic Engine — Core Authority, H5 Sessions & Two Compose Stacks** — [09-core-h5-adapter-integration.md](09-core-h5-adapter-integration.md)
- **Chapter 10: Six Ways A Doorbell Breaks An AI Worker, And The Durable Stream Beneath It** — [10-durable-event-consumption.md](10-durable-event-consumption.md)

## How to use this guide

1. Read the chapter once for the story and the boundary.
2. Re-read the invariant table and the diagrams with the code open.
3. Run at least one drill against the disposable Compose lab.
4. Answer the teach-back questions aloud before the owner review.
5. Keep three statuses separate: **verified locally**, **owner accepted**, and **submitted**. A green `make verify` is not an owner acceptance.

The chapters are teaching material, not a substitute for the evidence files. Every code citation is checked against the revision named in the chapter header.

## Milestone progression

| Milestone | Chapter | What it established | Verification record | Status |
| --- | --- | --- | --- | --- |
| F0 | 0 | Local Go binary, JWT identity, DM/group provisioning, membership, ordered send/history, and the original pending outbox table | [F0.md](../engineering/evidence/F0.md) | Historical baseline; acceptance recorded separately |
| F1.1 | 1 | Group leave, authorized removal, manager roles, the last-manager rule, lock ordering, and snapshot-linearizable revocation | [F1.1.md](../engineering/evidence/F1.1.md) | Locally verified; acceptance recorded separately |
| F1.2 | 2 | Public structural discovery, single-use invitations, and keyed idempotent group provisioning at revision `cbdfa9f` | [F1.2.md](../engineering/evidence/F1.2.md) | Locally verified; acceptance recorded separately |
| F2.1 | 3 | Separate `messaging worker`, schema v4 leases, token-fenced publication, metadata-only Hint v1, Redis ACL hardening, singleflight metrics, and bounded drain at revision `3658167` | [F2.1.md](../engineering/evidence/F2.1.md), evidence commit `b36e1a3`, tag `f2.1-verified` at `2c9b08e` | Locally verified; acceptance recorded separately |
| F2.2 | 4 | Authenticated WebSocket edge, six-step admission, Hint v1 fanout, per-dispatch and idle-sweep revocation, credential expiry, bounded backpressure, read-only Redis ACL, graceful drain, and client catch-up at revision `b506005` | [F2.2.md](../engineering/evidence/F2.2.md), raw excerpts `6cd5db6`, `F2.2.md` typo fix `6c520e9` | Owner accepted on 5 December 2026; merged at `0c43aec`; tag `f2.2-verified` at the final evidence/handoff baseline |
| F3.1 | 5 | Parity table, hand-computable fixture, deleted/duplicated-record tests, Go open-loop generator and readers, 5 Python parity syncers, one-clock instrumentation, generator headroom, a 5/5 measure-valid 20/10 one-core cell and a 5/5 valid 20/20 two-core resource cell; one preserved 20/20 one-core saturation failure | [F3.1.md](../engineering/evidence/F3.1.md), archive `f3.1-evidence-20261206.tar.gz`, gate `ba58673` | Owner authorized merge/tag; merged and pushed at `c08ac4c`; tag `f3.1-verified` at `283ceac`; `origin/main` `14984ee`. Audit remediation owner-accepted; merged and pushed at `feda339`; tag `f3.1-audited`; post-acceptance validation recorded. Milestone owner-accepted 6 December 2026; teach-back, academic review, submission and publication pending |
| F3.2 | 6 | Five Freestyle guests, one generator monotonic clock, 4-sample cross-host uncertainty, room-qualified identity and canonical audit, six-point Gate 5 conservation, strict Redis cap, and the `MaxIdleConns=4` backend-fork churn limit; 10/10 accepted trials and 5/5 paired C/D blocks | [F3.2.md](../engineering/evidence/F3.2.md), [baseline archive](../experiments/f3.2/baseline/README.md) (`b483dea`), verified & audited at `1ddebb6` | Owner-accepted on 7 December 2026 (`2026-12-07T13:43:07Z`, `approval.json` issued, `cells/cell-{C,D}` `accepted: true` `5/5` each; `675,000/675,000` measure bodies; Cell C `230.7/388.0/507.9 ms` vs Cell D `196.7/329.6/360.6 ms`; median paired deltas `+34.2/+58.4/+103.4 ms`); locally merged to `main` and tagged `f3.2-verified` (no push); teach-back, F6, submission and F4/F5 separate |
| F7.1 | 7 | Schema v5 as one append-only migration: nullable `created_at` backfilled from `outbox`, salted binary `send_hash` with Go/SQL parity, strict bounded metadata, caller inbox with unread counts, lock-free `MarkRead` with the `GREATEST` clamp, sender-only 30-second redaction tombstones plus `message.redacted.v1` with a 35-second client heal, hard group deletion with `retired_provision_keys`, and exact-origin HTTP CORS shared with the edge | [F7.1.md](../engineering/evidence/F7.1.md), [check-56e13dc.txt](../engineering/evidence/check-56e13dc.txt), [integration-56e13dc.txt](../engineering/evidence/integration-56e13dc.txt); verified locally at `56e13dc` on `f7.1/engine-readiness` (`make check` + `make verify` `94/94` in `381.611s`, 4 smoke checks, 107 SDK tests, 242+10 Go tests under `-race`) | **VERIFIED locally** & **owner-accepted on 15 December 2026**; teach-back and push remain separate and pending |
| F7.2a | 8 | Zero-runtime-dependency ES2019 TypeScript SDK (`@campusly/messaging-sdk`) with `./web` isolation and committed dual ESM/CJS `dist/`; 279 shared `/v1` compatibility fixtures with non-silent gap reporting; `TokenManager` monotonic renewal + 5s Core-outage degraded floor + CAS 401 retry; `RoomSyncer` cold-reload/post-probe healing, opaque `1006` probe and 3x`4401` breaker; `ReadSeqSyncer` + session dispose ordering; production pool/origin/hardening template (`idle == open`, fail-closed env, closed Redis ACL, exact origins) and live TS/CORS/WS verification | [F7.2a.md](../engineering/evidence/F7.2a.md), [check-7d9da05.txt](../engineering/evidence/check-7d9da05.txt), [integration-7d9da05.txt](../engineering/evidence/integration-7d9da05.txt); verified locally at `7d9da05` on `f7.2a/ts-sdk-readiness` (`make check` + `make verify` `95/95` in `312.185s`, 4 smoke checks, 107 Python SDK + 23 fixture tests, 95 production checks, TypeScript SDK 79+79 tests and 279+279 fixtures) | **VERIFIED locally at `7d9da05`** & **owner-accepted on 15 December 2026**; locally merged at `e73070d` and tagged `f7.2a-verified` (no push/publish); teach-back and any remote push/PR/publish remain separate and pending |
| F7.2b | 9 | Core/H5 adapter integration across three repositories: Ed25519 `messaging+jwt` minter with unique `jti` and forbidden human scopes; confused-deputy `client_key` isolation, two-phase provisioning + `groups/resolve` self-heal, Core-routed deletion tombstone, `LEFT JOIN LATERAL` principal directory; snapshot-fenced leased invite redemption under `max_uses=1` with lock order and `lease_token` fencing; H5 root-only SDK + uni adapters, `(userId, authEpoch)` session fence with single fenced Core 401 refresh and logout storage sweep, room history seeding + balanced refs, Core-outage continuity and `"Former member"` negative cache; isolated local-CAMS Compose bundle with API-only bridge network, exact origins, and live `30/30` headless-Chrome E2E | [core-h5-integration.md](../decisions/core-h5-integration.md), [check-88e8a87.txt](../engineering/evidence/check-88e8a87.txt), [integration-88e8a87.txt](../engineering/evidence/integration-88e8a87.txt), [e2e-f72b-88e8a87.txt](../engineering/evidence/e2e-f72b-88e8a87.txt); pinned at `campusly-messaging` `88e8a87`, `CAMS` `7a61ced`, `cams-h5` `cb83d0b`, raw evidence commit `0a3e217`, slim SDK pin `3251f9a` (`make check` + `make verify` `95/95` in `327.114s`, `107/107` Python SDK, `23/23` fixtures, `95/95` production, TS SDK sandbox `1/1` + `79/79` ESM/CJS with `279/279` fixtures, live local E2E `30/30` with 12 screenshots, zero uncaught JS exceptions/errors; Android `app-plus` device execution deferred per owner direction while static guardrails are `4/4` green) | **VERIFIED locally at `88e8a87` / `7a61ced` / `cb83d0b`** & **accepted on 15 December 2026**; locally merged to `campusly-messaging` `main` at `681d21c` and tagged `f7.2b-verified`; `CAMS`/`cams-h5` remain on task branches; teach-back, Core/H5 base-branch merges, and any further remote push/PR/deploy remain separate and pending |
| F8 | 10 | Schema v6 (`006_durable_consumers.sql`, `MinSupportedVersion = MaxSupportedVersion = 6`) durable member-scoped event consumption for `agent` principals: two-stage commit-visible sequencer (`app_event_streams`, `durable_events`, `durable_event_targets`), disjoint Domain A/B lock order, Option A immutable routing envelopes + live MVCC hydration honoring redaction tombstones and `members.joined_seq`, indexed sparse-room materialization, strict per-conversation FIFO (`consumer_deliveries_one_active_lease`), EPQ-safe contiguous `ack_seq`, 11 `/v1/subscriptions*` routes with `events:consume` + `kind == "agent"` (strict service/human delegation denial), 18+3 label-free metrics, contiguous-prefix 7-day retention sweeps (`worker` + `messaging sweep` CLI) + fail-closed `410 cursor_expired`, zero-dependency sync Python SDK + `sdk/python/pyproject.toml`, and 308 shared `/v1` v6 fixtures (`CAMS`/`campusly-ai-engine`/`cams-h5` untouched; `scope_kind = 'app'` push intake deferred to `F8b`/`F9`) | [F8.md](../engineering/evidence/F8.md), [check-cd74a36.txt](../engineering/evidence/check-cd74a36.txt), [integration-cd74a36.txt](../engineering/evidence/integration-cd74a36.txt), [pg-storage-cd74a36.txt](../engineering/evidence/pg-storage-cd74a36.txt); verified locally at `cd74a36` on `f8/durable-event-consumption` (`make check` + `make verify` `102/102` in `416.970s`, 5 smoke checks, 134/134 Python SDK, 25/25 fixture tests, 95/95 production checks, TS SDK sandbox 1/1 + 79/79 ESM/CJS with `SCHEMA_VERSION === 6`, Go real-PG 15 barrier suite `6.080s`) | **VERIFIED locally at `cd74a36`** — **OWNER ACCEPTANCE REQUIRED**; teach-back and any remote push/PR/publish remain separate and pending |
| F4–F5, F8b/F9 | — | Matched aggregation (`A2` vs `A3`), connection-pool/fault isolation, and app-scoped `service` push intake | [roadmap.md](../engineering/roadmap.md) | Separate authorization and scope |

Chapter 3 is pinned to the F2.1 revision `3658167`; its statements that F2.2 is "proposed" describe that checkout, not the F2.2 branch. Chapter 4 is the F2.2 chapter and supersedes that status. Chapter 5 is the F3.1 measurement chapter; it uses the F2.2 edge but does not add engine features.

## Chapter 0: Foundation

Begin with [scripts/smoke.py](../../scripts/smoke.py). Follow a send from the SDK request through HTTP authorization into [internal/storage/messages.go](../../internal/storage/messages.go) and migration 001. Draw the transaction boundary and locate the first point at which a response is safe. Then follow a retry through the same code. Run `make verify` in a disposable local lab and explain why deleting a client's local response cannot create an additional message when that client keeps its key.

| Term | Concrete meaning here |
| --- | --- |
| Principal | An app-scoped, typed subject that can hold membership. An agent and human can share a subject string. |
| Scope | An issuer-granted capability such as send. Membership still decides where it applies. |
| Sequence | The committed order inside one conversation. Other rooms advance independently. |
| Cursor | The last contiguous sequence a consumer has processed. Store separately per app, identity and conversation. |
| Outbox | Durable work recorded alongside the message, so a worker can find it later. |
| Backpressure | A consumer falls behind the producer. Bounded live queues turn unchecked memory growth into a recoverable disconnect. |
| Availability latency | Time from initiating a send until the authorized subscriber has the complete message body. |
| Manager | A `members.role='manager'` row. The role is protected by the last-manager rule; in F1.1 only a `service` with `members:write` can assign the role or remove another manager. |
| Last-manager guard | Reject with `409 last_manager` exactly when `K_before >= 1 && K_after == 0 && M_after >= 1`. One-person exit is allowed because `M_after = 0`; one-person demotion is not because the target remains. |
| Snapshot-linearizable revocation | `History` is one MVCC statement: membership and messages share one snapshot. An in-flight read that started before removal returns a pre-revocation prefix; a read by the removed principal that starts after removal returns `404 unavailable`. |
| EvalPlanQual | PostgreSQL's re-check of a concurrently locked or updated row. It does not give the statement a new snapshot, so a membership guard must run as a separate statement after `conversations ... FOR UPDATE`. |
| Rejoin vs ban | Leaving or being removed from an open group deletes the membership row but is not a ban. Rejoin restores `role='member'` and retained contiguous history; a previous manager role is lost. In F1.1, managed groups do not rejoin. |
| Keyed provisioning | A durable `(app, provision_creator, client_key)` namespace stored inline on `conversations`. An identical retry returns the original ID; changed visibility, admission, members, or roles returns `409 key_conflict`; keyless groups still allocate a new ID. |
| Provisioning hash | The lowercase SHA-256 hex of compact JSON `["group-provision-v1","group",visibility,admission,[[kind,sub,role],...]]`. Members sort by `(kind,sub)`, roles normalize to `member`/`manager`, and duplicates are rejected before hashing. |
| Public structural discovery | `GET /v1/discover/conversations` returns only public groups in the caller's app, with exactly `{id, kind, visibility, admission, created_at}`. It never returns history, `last_seq`, members, or counts, and grants no `history`/`send`/`join` authority by itself. |
| Keyset cursor | An opaque unpadded base64url JSON token carrying a microsecond `created_at` and UUID. Pages use `(created_at,id) < (cursor_time,cursor_id)` over `(created_at DESC,id DESC)`, with `limit+1` to detect a next page. |
| Post-lock `statement_timestamp()` | The clock used after acquiring `conversations ... FOR UPDATE`. `now()` is frozen at transaction start and would admit an invitation that expired during the lock wait; a new statement's `statement_timestamp()` sees the post-wait time. |
| Confused-deputy revoke nesting | `POST /v1/conversations/{id}/invitations/{invite_id}/revoke` binds the invitation to the named room. An app-scoped `invites:write` service cannot revoke room B's invitation through room A; a cross-room attempt is `404`. |
| Superseded invitation | A pending invitation consumed by the invitee's open-group `POST /join`, so it cannot be reused after a later leave or removal. An overdue pending invitation becomes `expired` instead. |
| False-safety `409 invite_accepted` | Revoking an accepted invitation returns `409`, not `204`, because acceptance is terminal and revocation is not removal. If the invitee is currently present, the membership still exists; use `members/remove` with `members:write` to remove current access. |
| Lazy expiry | List, accept, and decline paths treat `expires_at <= statement_timestamp()` as not live without writing. `revoke`, re-invite, or open join may transition an overdue row to `expired`; the row can remain physically `pending` until then. |

**Teach-back questions**

1. Draw the two possible database states after a timeout. Which fields let the server resolve them?
2. Why may a public group deny history? How does a private group with open admission differ from one with managed admission?
3. Can the service that provisioned a DM read it with its provisioning credential? Trace both checks.
4. What stops a valid agent credential from naming a human as sender? What must change when the issuer rotates a signing key?
5. If the same event is published twice and an offline subscriber sees neither copy, which metrics and recovery paths capture the two outcomes?
6. Compare a receipt-only trial with a trial that also fetches a body. Which timestamps make them comparable? Why might receipt minus ACK be negative?
7. Which F0 observation supports independent execution and what additional test would show a bound on live revocation?

For code-level reading, start with PostgreSQL row locking, RFC 8725's algorithm and audience guidance, then Redis delivery semantics. For the report, read Dean and Barroso on tail latency and explain which arguments depend on scale. Links are in the [report bibliography](../reports/standalone-messaging.md). Owner comprehension and acceptance remain pending until the owner can explain the paths and limitations.

## F1.1 teach-back teaser

Chapter 1 follows a removal, a retry, a leave, and an in-flight history poll through one conversation row. Before reading it, try these:

1. A `Send` and a `RemoveMember` block on the same conversation row. Which one wins, and what does the loser observe?
2. Why can a `History` read by the removed principal that started before removal return `200` with old messages, while one that starts after removal returns `404`?
3. Why does the last-manager rule allow a one-person group to empty but reject demoting its sole manager?
4. Where would `human:..` go if management targets were path segments, and why is a JSON body safer?
5. What must a client not retry after an uncertain `remove_member`, and why?

[Read Chapter 1: Group Lifecycle, Revocation & Lock Ordering →](01-group-lifecycle-and-revocation.md)

## F1.2 teach-back teaser

Chapter 2 follows a timed-out group create, a public directory page, an invitation that expires behind a row lock, and an accepted invitation that is replayed after a rejoin. Before reading it, try these:

1. A keyed group create commits but the response is lost. The retry has the same key, reordered members, and a member who has since left. What does the server return, and which table does it deliberately not read?
2. Why can a `public/managed` group appear in discovery while `POST /join` still returns `404`? Which five fields may the directory expose?
3. An accept waits on `conversations ... FOR UPDATE` while the invitation expires. Why would `now()` admit it, and which clock does the post-lock check use?
4. Why does revoking an accepted invitation return `409 invite_accepted` instead of a reassuring `204`, and what operation actually removes access?
5. An accepted invitee leaves and independently rejoins an open group. What does replaying the old accept return, and what must remain unchanged in `members`?

[Read Chapter 2: Invitations, Discovery & Idempotent Provisioning →](02-invitations-discovery-and-idempotent-provisioning.md)

## F2.1 teach-back teaser

Chapter 3 follows a message that commits while the broker is down, a worker that claims it, a publish that succeeds just before a crash, and a replacement worker that publishes the same `event_id` again. Before reading it, try these:

1. Redis is stopped when a message is sent. Which operation fails: the send, the history read, the API's `/readyz`, or the worker's `/readyz`? Why?
2. Why must `next_attempt_at` equal `leased_until` on an active lease, and what could go wrong if the schema allowed two independent clocks?
3. A publish starts inside the lease and finishes 100 ms after `leased_until`, but no other worker has reclaimed the row. Should the mark succeed, and why is the token a better predicate than the clock?
4. `PUBLISH` returns `0`. Is that a failure, a retry, or a success? What would happen to a quiet room if it were treated as a failure?
5. A worker is killed after `PUBLISH` and before the mark commits. What does the subscriber see, how many messages are in history, and what must a consumer do with the duplicate?
6. The mark fails transiently after a successful publish. How many `PUBLISH` calls and how many mark attempts should occur, and what happens if all of them fail?
7. Nine `/metrics` scrapes arrive at once and the database driver hangs. How many queries run, when does each caller return, and why is the caller timer `StatsTimeout + 50ms` rather than exactly `StatsTimeout`?
8. Which F2.1 claims are verified locally, which were F2.2 work at the time of Chapter 3, and which are explicitly not claimed at all?

[Read Chapter 3: Outbox Worker, Leases & Redis Hints →](03-outbox-worker-and-redis-hints.md)

## F3.1 teach-back teaser

Chapter 5 follows a sender's `200`, a hint that arrives before the ACK, a first fetch that misses the body, and a 20/20 one-core run that saturates the database. Before reading it, try these:

1. Why would a hint-only benchmark overstate delivery? Which two operations must the complete-body end point include?
2. The generator and readers are separate processes. Why is a host `CLOCK_MONOTONIC` required, and why can a serialized `time.Time` or wall clock not join them?
3. The fixture has a hint before the sender ACK and a first fetch that returns an empty page. What should the analysis do in each case, and what must it never do with a missing record?
4. At 20 readers and 20 sends/s on one PostgreSQL core, the database is 90.6% busy and 220 measured offers are skipped. Why is the p99 invalid, and which two things would you change first?
5. The two-core cell reaches p99 474 ms. Which other variables changed with the second core, and what cell would isolate the database effect?
6. Why did connection-pool or `shared_buffers` tuning not address the bottleneck? What did the accepted cells' 99.81–99.96% buffer hit ratios and measure-window transaction rates tell you, and why is the saturated pilot's 99.985% not a Cell B figure?
7. What would falsify the database-bottleneck interpretation, and what is the next experiment for F4?

[Read Chapter 5: Measuring the Last Mile →](05-measuring-the-last-mile.md)

## F3.2 teach-back teaser

Chapter 6 follows eight rooms whose first messages are all `seq=1`, a
completion stamped on a generator clock while five guests keep their own, a
547 ms public-ingress spike at 08:00 UTC, and a database whose SQL takes
0.04 ms while a handler waits 42 ms. Before reading it, try these:

1. Cell D has eight canonical messages with `seq=1`. Why does a join on
   sequence alone produce a plausible, wrong table, and which two
   identifiers must qualify the join?
2. The outbox `created_at` is a database timestamp and the applied time is
   monotonic on the generator. Why can they not be subtracted, and what
   does a four-sample `sync_uncertainty_ns` actually bound?
3. Gate 5 reports `149,999` `publish_subscriber_sum` / frames (`C-r0`) or
   `149,975` `publish_subscriber_sum` / `149,880` WS hints (`C-r3`) while
   `150,000/150,000` total trial bodies (`120,000/120,000` measure bodies)
   are verified. How do raw `recipients.jsonl` and flat trailing scrapes
   distinguish a clean-shutdown reader exit after recovery from a 1 s scrape
   lag or a lost message?
4. At 08:00 UTC the `overhead-on` p99 jumps to 832.6 ms while
   `probe-generator` records `tls=372.3 ms` and `http_total=547.5 ms` on a
   static `GET /` → `404`. What did that prove, and why is the 404 a
   feature rather than a failure?
5. Redis uses `5.0%–6.1%` of its 1 vCPU cap and the revalidation SQL
   averages `0.04 ms`, yet the edge handler mean is `42 ms`. Where did the
   time go, and which `sql.DBStats` counters expose it?
6. Why is PostgreSQL kernel `system` CPU above `user` CPU when every SQL
   statement is sub-millisecond, and why must F4 not simply raise
   `MaxIdleConns` inside the A3 comparison?
7. Why does the cell report five per-trial nearest-rank percentiles instead
   of pooling 675,000 recipients, and why do the same-window Blocks 1, 3
   and 4 matter to the paired conclusion?
8. What will A3 change in F4, what will it leave untouched, and why is a
   flat p99 with 200× fewer broker frames a result rather than a failed
   experiment? Where is the line between `candidate` and `accepted`?

[Read Chapter 6: One Clock, Many Machines →](06-one-clock-many-machines.md)

## F7.1 teach-back teaser

Chapter 7 follows a migration that could reopen every old recall window, a recalled short word that must still replay, a receipt that could print `-1`, a deleted group that could come back, a recall hint lost while a phone was offline, and a browser that cannot read a `409`. Before reading it, try these:

1. Why would `ADD COLUMN created_at NOT NULL DEFAULT now()` reopen the 30-second recall window on every v4 message, and where does the backfill get the real time?
2. Why is `send_hash` binary length-prefixed and salted with `uuid_send(id)`, how does binary framing prevent Go-vs-SQL HTML-escape drift on v4 `body` backfill, and why must `metadata` be canonicalized without HTML escaping?
3. Why does `MarkRead` deliberately avoid `conversations ... FOR UPDATE`, and how does `GREATEST(c.last_seq, m.read_seq)` stop `unread_count` from going negative under `EvalPlanQual`?
4. A keyed group is hard-deleted and the original `Create` retries late. Why is a mandatory post-insert check on `retired_provision_keys` required even when the `INSERT` succeeded, and why is the reply self-FK `NO ACTION` rather than `RESTRICT`?
5. Why must the SDK accept a `message.redacted.v1` hint at or below the cursor, and what event anchors the 35-second offline heal window?
6. Why must a `409 key_conflict` carry `Access-Control-Allow-Origin`, and why does preflight run before auth and the `405` wrapper?

[Read Chapter 7: Engine Readiness, Schema v5 & The Clean Pre-Launch Contract →](07-engine-readiness-and-schema-v5.md)

## F7.2a teach-back teaser

Chapter 8 crosses from the Go server into a browser tab, Node and an Android `app-plus` V8 context that lacks `window`, `URL`, `TextEncoder` and `AbortController`, and then into three languages that must agree byte-for-byte on JSON. Before reading it, try these:

1. Why can a TypeScript SDK using `fetch`, `URLSearchParams` and `AbortController` pass every browser test and still throw on the phone? Which compile-time, scan-time and runtime checks close that gap?
2. Why does `npm` force the package manifest to the repository root, and why must `sdk/ts/dist/` be committed with its own ESM/CJS `package.json` markers?
3. `9007199254740992` and `9007199254740993` are distinct server `int64` values. Where does the SDK stop JavaScript from collapsing them, and why are fixture payloads stored as `body_text` strings?
4. A token's wall clock says it has five minutes left, but the device clock jumps forward an hour. Why does `TokenManager` still refresh on schedule, and what exactly remains usable during a ten-minute Core outage?
5. Three concurrent requests get `401 invalid_credential` with the same token. How many provider refreshes and HTTP retries occur, and what happens if the provider returns the same token?
6. A cold-started client has cursor `2`, an empty cache and no seed messages. How does it heal an offline recall on `seq=2` *and* a recall on a probe-delivered `seq=3`? Why is a backward-only probe insufficient?
7. The production template sets the API pool to `16/16` instead of the dev default `16/4`. What problem does that prevent, and why do `CORS_ALLOWED_ORIGINS` and `WS_ALLOWED_ORIGINS` require exact origins without `*`?

[Read Chapter 8: Beneath The Browser — TypeScript SDK, Hostile Runtime & Cross-Language Boundaries →](08-typescript-sdk-and-client-boundaries.md)

## F7.2b teach-back teaser

Chapter 9 follows Core's Ed25519 credential minter, two databases with no distributed transactions, a `max_uses=1` invite race, an H5 session that outlives Core's 15-minute access token and must survive an account switch, and two Compose stacks that cannot share `db`/`redis` DNS. Before reading it, try these:

1. Why does Core need a unique `jti` in every minted token, and why are `public.json` and JWS segments encoded with different Base64 variants?
2. Which three scopes are structurally forbidden on human messaging tokens, and how do fresh service tokens still authorize provision, role changes, and Core-routed deletion?
3. How does Core isolate one user's `client_key` from another's, and why must `provision_body` be stored verbatim in JSONB?
4. A group create commits `provisioning` and then its Engine HTTP call times out. What does the caller see, and how does `groups/resolve` self-heal the row without a DB transaction held across HTTP?
5. Two users redeem a `max_uses=1` invite while another request holds a lease that expires after its Engine member snapshot. Which snapshot decides whether the lease can be released, and what happens on ambiguous `502`/`504`/timeout versus concrete `404`/`503`?
6. Why does group deletion route through Core instead of the human's Engine token, and what residual TOCTOU remains documented?
7. Why must every H5 async continuation be fenced by `(userId, authEpoch)`, and where are `msg:v1:<uid>:*` and `cams.chat.cache.v1:<uid>` swept on logout?
8. Why did attaching the CAMS backend to Messaging's default Compose network risk its `db` and `redis` connections, and which CDP events and WebSocket identifiers keep the E2E from passing falsely?

[Read Chapter 9: Five Ways A Product Adapter Breaks A Generic Engine — Core Authority, H5 Sessions & Two Compose Stacks →](09-core-h5-adapter-integration.md)

## F8 teach-back teaser

Chapter 10 follows a Redis doorbell that drops work during a twenty-second AI call, a non-transactional `BIGSERIAL` gap under `READ COMMITTED`, a 5,000-event noisy room that cannot starve a quiet room, an `EvalPlanQual` cursor jump, a recalled message that cannot leak from a delivery copy, and a seven-day retention sweep that refuses to punch a hole. Before reading it, try these:

1. Why could F8 not reuse `outbox` and Hint v1 as a durable task queue for an AI agent? Name three structural reasons.
2. How does the two-stage commit-visible sequencer (`insert_order` with `event_seq = NULL` → three-statement `SequenceDurableEvents`) eliminate MVCC sequence-visibility gaps without serializing hot `Send` writes on one global lock?
3. Why does `durable_events` carry zero foreign keys (not even to `app_event_streams` or `conversations`), and how do Domain A and Domain B lock orders remain cycle-free?
4. How does sparse-room `UNION ALL` materialization skip 5,000 noisy-neighbor events in one step, and what two boundaries (`members.joined_seq` and `created_head_seq`) stop pre-join content and ancient lifecycle replay?
5. Why does `Lease` compute `room_heads` (`DISTINCT ON (conversation)`) *before* filtering `next_attempt_at <= statement_timestamp()`, and why does `requeued_from_terminal = true` stay excluded from `ack_seq`?
6. Under Option A, why does `consumer_deliveries` copy immutable routing headers while still joining live `messages` on `Lease`, and what prevents a recalled message's `reply_to_seq` or `mentions` from leaking?
7. How does `SweepDurableEvents` avoid creating `event_seq` holes when an old timestamp commits after a newer one, and why must `Lease` fail closed with `410 cursor_expired` while `Ack`/`Nack`/`Extend` stay allowed?
8. What stops a `service` token holding `events:consume` from consuming an agent's events, and why must `DurableConsumer` never auto-retry an uncertain `lease` call or auto-reset on `410`?

[Read Chapter 10: Six Ways A Doorbell Breaks An AI Worker, And The Durable Stream Beneath It →](10-durable-event-consumption.md) · [Read the companion essay: A hint is not a durable task →](../blogs/hint-vs-durable-task.md)

## F2.1 glossary

These terms are used throughout Chapter 3. The earlier glossary still applies.

| Term | Concrete meaning here |
| --- | --- |
| Outbox row | A durable `(app, conversation, seq, event_type)` row inserted in the same transaction as the message. It is the message's "this history position still needs a hint" record, not the message itself. |
| Worker subcommand | `messaging worker`, the operational process that claims outbox rows, publishes hints, and serves `/healthz`, `/readyz`, and `/metrics`. The API process has no Redis client. |
| Lease | A time-bounded claim on one outbox row, identified by `lease_token`, with `leased_until` and a unified `next_attempt_at`. It is not a PostgreSQL row lock held across network I/O. |
| Unified eligibility clock | `next_attempt_at` is the only "when may a worker touch this row?" time. While leased it equals `leased_until`; after publication it is `NULL`; on retry it is the future retry time. |
| Claim transaction | One explicit `READ COMMITTED` transaction using `MATERIALIZED ... FOR UPDATE SKIP LOCKED` over at most one row. It commits before Redis is touched. |
| Token-only fencing | Mark and release require the exact `lease_token` plus `published_at IS NULL`. A stale token affects zero rows and returns `ErrLeaseLost`; the clock is not the fence. |
| Remaining-lease publish budget | The publish context is capped at `min(publish_timeout, remaining_lease)`, so dial, TLS, `AUTH`, the command, and the stale-socket retry cannot run past the local lease window. |
| Hint v1 | The seven-field metadata payload: `schema_version`, `event_id`, `event_type`, `app`, `conversation_id`, `seq`, `created_at`. It carries no text, sender, message ID, client key, lease token, or mention list. |
| Zero-subscriber success | Redis `PUBLISH` returning `0` means the broker accepted the command with no current subscriber. The worker counts it and marks the row; retrying would pin the backlog forever. |
| At-least-once hint delivery | A crash or lost reply between `PUBLISH` and the mark can produce a duplicate `event_id`. The canonical message remains one row; consumers deduplicate and recover from history. |
| Canonical history | PostgreSQL `messages(seq)`, read through `GET /v1/conversations/{id}/messages?after=<cursor>`. Hints may be out of order; history defines the order. |
| Backlog | `messaging_outbox_backlog`: unpublished outbox rows for the worker's app. A missing worker makes this grow. |
| Oldest unpublished age | `messaging_outbox_oldest_unpublished_age_seconds`: age of the oldest unpublished row, clamped at zero. It makes a stall visible. |
| Active leases | `messaging_outbox_active_leases`: unpublished rows with a live token. It distinguishes "leased and in flight" from "waiting". |
| Singleflight metrics | One shared `OutboxStats` query serves overlapping `/metrics` scrapes. Each caller is bounded by `StatsTimeout + 50ms`; a statistics error returns `503`, not zero. |
| Broker cooldown | A worker-level equal-jittered sleep after a failed publish, doubling from `250ms` to `2s`, so a prolonged outage does not amplify database writes across a backlog. |
| Invalid-event backoff | A local Hint v1 encoding failure releases the row with a fixed `5m` delay and increments `messaging_outbox_invalid_events_total`; the row is parked, not deleted. |
| Drain | On shutdown the worker stops claiming, flips `/readyz` to unready, finishes or releases in-flight work within `8s`, and exits inside Compose's `12s` grace. |
| Schema v4 | The outbox lease schema: four columns, six named `CHECK` constraints, and three partial B-tree indexes, registered with a SHA-256 checksum and `MinSupportedVersion = MaxSupportedVersion = 4`. |
| Label-free metrics | All 17 `messaging_outbox_*` families have no app, room, event, error-string, or credential labels. Structured JSON logs follow the same rule. |

## F2.2 teach-back teaser

Chapter 4 follows a credential in a URL, a removal that is only a database row, a hint that lands between `SUBSCRIBE` and `ready`, a phone that reads too slowly, a Redis connection that looks alive, a deploy that must end on purpose, and a sender ACK that races its own hint. Before reading it, try these:

1. Why is a WebSocket credential in `?token=` worse than one in the first frame, and why does the edge ignore `Cookie` instead of rejecting it?
2. Why does the edge need two membership checks, and what does each one prevent? Which check guarantees that a socket denied at or before check #1 opens zero Redis subscriptions, and what can still happen between `SUBSCRIBE` and check #2?
3. A hint is published after `SUBSCRIBE` is acknowledged but before `ready`. Where does it go, and why is it not lost?
4. A member is removed and no message is sent. How does the socket close, and why is the sweep anchored to `lastCheckStartedAt` rather than to the return of the last write?
5. A token expires. Which close code is used, and why must it not increment the revocation counter?
6. A client stops reading. What are the queue bounds, what does the edge do instead of dropping the oldest hint, and what must the client do next?
7. Redis is alive at the TCP level but its Pub/Sub application path is dead. Which keepalive detects that, and what exact reply does it require?
8. The HTTP ACK for `seq=4` arrives after the live hint for `seq=4`, and a concurrent sender owns `seq=5`. What must `record_sent_message` do with `seq=6`, and what must it never do?

[Read Chapter 4: Live Transport, WebSocket Edge & Reconnect →](04-live-transport-and-websocket-edge.md)

## F2.2 glossary

These terms are used throughout Chapter 4. The earlier glossaries still apply.

| Term | Concrete meaning here |
| --- | --- |
| Hint v1 envelope | The server frame `{"type":"hint","hint":{...}}` around the unchanged seven-field Hint v1. The transport adds only the discriminator; no body, sender, message ID, client key, lease token, attempt count, or mention list. |
| Two-sided admission | `IsMember` #1 before the Redis `SUBSCRIBE` and `IsMember` #2 after the `SUBSCRIBE` ACK but before `ready`. The first prevents an unauthorized broker dial; the second catches a removal committed during the subscribe. |
| Pre-`ready` buffering | Hints that arrive after the `SUBSCRIBE` ACK are queued before `ready` and forwarded only after the second membership check and the ready write. The same bounded queue applies before and after admission. |
| Per-dispatch revalidation | One lock-free `SELECT EXISTS` membership query immediately before every outbound hint write. A false result closes `4403`; a database error or timeout fails closed with `4503` and drops the hint. |
| Idle sweep anchor | The next idle membership sweep is `lastCheckStartedAt + WS_REVALIDATION_INTERVAL`, not the return time of the last write. A slow write consumes the revocation budget instead of extending it. |
| `effectiveExpiry` | `exp + identity.ClockLeeway` (`5s`), used at admission, before `ready`, before every write, in the write-deadline clamp, and in the expiry timer. At equality the credential is expired; the close is `4401`, not a revocation. |
| Single-writer lock ordering | Only the serve goroutine writes application frames. `Server.mu` governs the session map and capacity; `session.mu` governs the connection, terminal status, queue, and heartbeat. The code never holds `Server.mu` while taking `session.mu`; `Drain` snapshots under `s.mu`, releases it, then calls `x.stop`. |
| In-flight-inclusive backpressure | The `256`-hint or `64 KiB` queue bound includes the frame currently being written. Overflow clears the queue, closes the subscription, and attempts `4409 ("slow consumer; resync history")`; a write timeout degrades to a transport close. |
| Subscribed-mode RESP2 keepalive | In RESP2 subscribed mode, `PING <nonce>` must be answered by `["pong", <nonce>]`, not `+PONG`. A missing or mismatched pong closes `4503`, so the client reconnects and catches up through history. |
| Nil-UUID canary | `/readyz` subscribes and unsubscribes on `messaging:v1:app:<app>:conv:00000000-0000-0000-0000-000000000000`. The channel matches the ACL pattern, never collides with a generated room, and proves schema v4 plus authenticated `SUBSCRIBE` capability. |
| `RoomSyncer` catch-up invariant | Page history while `len(page) == limit` or `max_hint_seq > cursor`; apply only `seq == cursor + 1`; advance contiguously; stop only when the page is short and no hint is above the cursor. The trigger is `hint.seq > cursor`, never `hint.seq > cursor + 1`. |
| Hint-before-ACK | A sender's live hint can advance the cursor before its HTTP ACK returns. `record_sent_message` ignores `s <= cursor`, applies `s == cursor + 1`, and buffers `s > cursor + 1` while fetching the missing range; it never jumps the cursor. |

## F3.2 glossary

These terms are used throughout Chapter 6. The earlier glossaries still apply.

| Term | Concrete meaning here |
| --- | --- |
| One-clock distributed endpoint | Scheduled send to contiguous canonical body applied, with both timestamps taken from the generator's `CLOCK_MONOTONIC`. The five-machine path is inside one interval, not stitched together from host clocks. |
| Gate 5 conservation | Six per-trial counts reconciled in one contract: writes to outbox, active subscriptions, publish subscriber sum, broker frames received, WebSocket hints written, and recipient bodies applied. The outer window uses exact integers; a missing counter is unavailable, not zero. |
| `sync_uncertainty_ns` | Per-guest bound from four RTT probes: `skew + rtt/2` of the tightest sample. It bounds clock-alignment error; it does not synchronize clocks or license subtracting host time from the end-to-end interval. |
| Interior vs outer window | Interior keeps only samples at least `delta` inside the warmup and measure edges and is used for rates. Outer is the first and last sample and is used for exact integer conservation. |
| `MaxIdleConns` backend-fork churn | Stock pools `api 16/4`, `edge 12/4`, `worker 4/2`. At high concurrency the four idle slots are exceeded, returned connections are closed, PostgreSQL forks replacement backends, and kernel `system` CPU rises around sub-millisecond SQL. |
| `probe-generator` | A separate prober on the generator that polls `GET /` on the managed TLS ingress and accepts `404`. It proves DNS, TCP, TLS and HTTP TTFB without adding a request to the API or the measured route. |
| Least-privilege `f32_telemetry` | A PostgreSQL login with `NOSUPERUSER`, no schema rights, `pg_read_all_stats`, and read-only default transactions; Redis `monitor` may only `ping`, read `INFO` and query `PUBSUB NUMSUB`. The observer cannot change service state or read message content. |
| Strict Redis cgroup cap | The Redis container is fixed at `cpus: "1.0"`, `mem_limit: 2g`, `memswap_limit: 2g`; the analyzer fails under `--strict-redis-cap` if the cgroup quota or memory limit does not match. |
| Trial-level non-pooled aggregation | Cell statistics summarize five independent per-trial nearest-rank percentiles. Recipients are never pooled across trials; the trial is the independent unit and the spread is part of the result. |
| `candidate` vs `accepted` separation | `candidate` means qualification and eligibility are complete. `accepted` requires an owner `approval.json` binding the qualification and criteria SHA-256. Analysis never accepts; merge, tag and push are further separate authorizations. |

## F8 glossary

These terms are used throughout Chapter 10 and *A hint is not a durable task*. The earlier glossaries still apply.

| Term | Concrete meaning here |
| --- | --- |
| Two-stage commit-visible sequencer | Hot room writers insert `durable_events` with `insert_order` and `event_seq = NULL` (zero global lock); `SequenceDurableEvents` later locks `app_event_streams FOR UPDATE` in three separate `READ COMMITTED` statements and assigns contiguous `event_seq` only to already-committed rows. |
| Domain A / Domain B lock order | Two write-lock domains: Domain A locks `conversations -> members -> ... -> durable_events(INSERT NULL) -> durable_event_targets(INSERT) -> retired_provision_keys`; Domain B locks `app_event_streams -> consumer_subscriptions -> consumer_deliveries -> durable_events(UPDATE/DELETE) -> durable_event_targets(CASCADE)`. Domain A never locks Domain B's exclusive tables (`app_event_streams`, `consumer_subscriptions`, `consumer_deliveries`), Domain B never locks Domain A's room tables, and Domain A's `durable_events` inserts remain invisible until commit, preventing wait-for cycles by construction. |
| Option A routing envelope | `durable_events` and `consumer_deliveries` store immutable routing headers only — never message `body` or `metadata`. `Lease` hydrates live `messages` in one MVCC snapshot, honoring redaction tombstones and revocations while decoupling 7-day stream sweeps from already-materialized deliveries. |
| Join floor (`members.joined_seq`) | The conversation `last_seq` recorded on new membership admission (`Join`, `AddMember`, `AcceptInvitation`; existing v5 rows backfilled to `0`). Member-scoped content checks require `e.seq > m.joined_seq`, blocking pre-join and absence-gap leakage. |
| `created_head_seq` | The sequenced `last_event_seq` captured at subscription creation or explicit `reset`. Under `join_floor`, lifecycle events (`member.added.v1`, `member.removed.v1`, `conversation.deleted.v1`) materialize only for `e.event_seq > created_head_seq`. |
| Sparse-room `UNION ALL` materialization | Lazy pull-materialization driving from `members_principal_inbox` into partial index `durable_events_room_stream` plus `durable_event_targets`, jumping `scan_seq` to `last_event_seq` in one indexed pass when fewer than 500 events match. |
| `consumer_deliveries_one_active_lease` | Partial unique index `ON consumer_deliveries (subscription_id, conversation) WHERE state = 'leased'`, enforcing strict per-conversation FIFO at the SQL layer while unrelated rooms lease in parallel. |
| `requeued_from_terminal` | Flag set when a `quarantined` delivery is explicitly requeued (`attempt_count = 0`, `requeue_count + 1`). Excluded from `MIN(event_seq) - 1` so an old requeued retry never stalls or rewinds the contiguous `ack_seq` watermark. |
| `acked_lease_token` | Token persisted when an item transitions to `acked` (while active `lease_token` clears to `NULL`), enabling idempotent batch `Ack` retries to distinguish `already_acked` from `lease_lost`. |
| Contiguous-prefix retention sweep | `SweepDurableEvents` deletes only expired rows strictly before the earliest unexpired `event_seq`, advancing `trim_seq` to the max deleted `event_seq` in the same transaction so no `event_seq` hole can appear. |
| Fail-closed `410 cursor_expired` | Returned by `Lease` whenever `scan_seq < trim_seq` without mutating `scan_seq`. In-flight `Ack`/`Nack`/`Extend` stay allowed; recovery requires inspecting watermarks on `GET /v1/subscriptions/{sub_id}`, resyncing history, and calling explicit `POST .../reset`. |
| Service delegation denial | Every `/v1/subscriptions*` route enforces both scope `events:consume` and `kind == "agent"` before path/body parsing; `service` and `human` tokens always receive `403 scope_denied` and no `principal` override is accepted. |

## Reading list and evidence

- [Chapter 1: Group Lifecycle, Revocation & Lock Ordering](01-group-lifecycle-and-revocation.md)
- [Chapter 2: Invitations, Discovery & Idempotent Provisioning](02-invitations-discovery-and-idempotent-provisioning.md)
- [Chapter 3: Outbox Worker, Leases & Redis Hints](03-outbox-worker-and-redis-hints.md)
- [Chapter 4: Live Transport, WebSocket Edge & Reconnect](04-live-transport-and-websocket-edge.md)
- [Chapter 5: Measuring the Last Mile](05-measuring-the-last-mile.md)
- [Chapter 6: One Clock, Many Machines](06-one-clock-many-machines.md)
- [Chapter 7: Engine Readiness, Schema v5 & The Clean Pre-Launch Contract](07-engine-readiness-and-schema-v5.md)
- [Chapter 8: Beneath The Browser — TypeScript SDK, Hostile Runtime & Cross-Language Boundaries](08-typescript-sdk-and-client-boundaries.md)
- [Chapter 9: Five Ways A Product Adapter Breaks A Generic Engine — Core Authority, H5 Sessions & Two Compose Stacks](09-core-h5-adapter-integration.md)
- [Chapter 10: Six Ways A Doorbell Breaks An AI Worker, And The Durable Stream Beneath It](10-durable-event-consumption.md)
- [A hint is not a durable task (F8 essay)](../blogs/hint-vs-durable-task.md)
- [F2.1 local verification evidence](../engineering/evidence/F2.1.md)
- [F2.2 local verification evidence](../engineering/evidence/F2.2.md)
- [F3.1 local verification evidence](../engineering/evidence/F3.1.md)
- [F3.2 cloud lab evidence](../engineering/evidence/F3.2.md)
- [F7.1 local verification evidence](../engineering/evidence/F7.1.md)
- [F7.1 exit handoff](../handoff/F7.1.md)
- [F7.2a local verification evidence](../engineering/evidence/F7.2a.md)
- [F7.2a exit handoff](../handoff/F7.2a.md)
- [F7.2b local check at 88e8a87](../engineering/evidence/check-88e8a87.txt), [integration at 88e8a87](../engineering/evidence/integration-88e8a87.txt), [live local E2E at 88e8a87](../engineering/evidence/e2e-f72b-88e8a87.txt)
- [F8 local verification evidence](../engineering/evidence/F8.md)
- [F8 exit handoff](../handoff/F8.md)
- [Schema v6 durable-consumer decision](../decisions/durable-consumers.md)
- [Core/H5 integration decision](../decisions/core-h5-integration.md)
- [Outbox delivery decision](../decisions/outbox-delivery.md)
- [Live transport decision](../decisions/live-transport.md)
- [Schema v5 decision](../decisions/schema-v5.md)
- [TypeScript SDK decision](../decisions/typescript-sdk.md)
- [Generic integration guide](../contracts/integration-guide.md)
- [Messaging v1 contract](../contracts/protocol.md)
- [Standalone messaging report](../reports/standalone-messaging.md)
- [Roadmap](../engineering/roadmap.md)

Owner comprehension remains pending until the owner can explain the paths and limitations of each verified milestone. F2.1 is locally verified at `3658167` with evidence commit `b36e1a3` and tag `f2.1-verified` at `2c9b08e`. F2.2 is locally verified at `b506005` with raw evidence excerpts at `6cd5db6` (`F2.2.md` `12/4` pool-default prose fix at `6c520e9`); it is **merged to `main` at `0c43aec`**, **tagged `f2.2-verified` at `3f3e24f`**, and **owner accepted on 5 December 2026**; teach-back remains separate. F3.1 is measured at `d5196c5`/`a6cae93`, frozen at `ba58673`, merged and pushed at `c08ac4c` with tag `f3.1-verified` at `283ceac`. The audit remediation is owner-accepted, merged at `87eb86e` and pushed at `feda339`, tagged `f3.1-audited`; `f3.1-verified` remains the pre-audit baseline. A post-acceptance functional validation run is recorded in the evidence. F3.1 is owner-accepted on 6 December 2026; teach-back, academic review, submission and publication are pending. F3.2 is measured at execution `bfd1ea3` (engine `1cc06b0`, telemetry analyzer `f012e79`), archived at `b483dea` (`10/10` trials, `5/5` paired C/D blocks, `675,000/675,000` measure bodies, with three interrupted prior attempts preserved), verified clean-tree and cross-family audited (`PASS`) at `1ddebb6`, and **owner-accepted on 7 December 2026 (`2026-12-07T13:43:07Z`)** with owner `approval.json` records issued (`cells/cell-{C,D}/acceptance.json` `accepted: true`, `5/5` each under `--require-approved`), locally merged to `main`, and locally tagged `f3.2-verified` (no push); teach-back, F6 coursework assembly, submission, publication, and F4–F8 remain separate. F7.1 is **VERIFIED locally** at `56e13dc` (`56e13dc4d060d008f47ea0196c1451fc7643d1d0`) on `f7.1/engine-readiness` (`make check` + `make verify` `94/94` in `381.611s`, 4 smoke checks, 107/107 SDK tests, 242+10 Go tests under `-race`, 178/178 analysis and telemetry tests) and **owner-accepted on 15 December 2026**, with raw excerpts [check-56e13dc.txt](../engineering/evidence/check-56e13dc.txt) and [integration-56e13dc.txt](../engineering/evidence/integration-56e13dc.txt) and bounded claims in [F7.1.md](../engineering/evidence/F7.1.md); no merge or tag SHA beyond `56e13dc`/`133b409` is claimed here, and teach-back and any remote push remain separate and pending. F7.2a is **IMPLEMENTED, TESTED, AND LOCALLY VERIFIED** at `7d9da05` (`7d9da05633f21ae63cb3a14615e85dc3127acc02`) on `f7.2a/ts-sdk-readiness` (`make check` + `make verify` `95/95` in `312.185s`, 4 smoke checks, 107/107 Python SDK tests, 23/23 Python fixture tests with `executed=204 skipped_ts_only=75`, 95/95 production checks, TypeScript SDK 79/79 ESM + 79/79 CJS with `279/279` fixtures each, `node:vm` sandbox 1/1), with raw excerpts [check-7d9da05.txt](../engineering/evidence/check-7d9da05.txt) and [integration-7d9da05.txt](../engineering/evidence/integration-7d9da05.txt) and bounded claims in [F7.2a.md](../engineering/evidence/F7.2a.md); **owner-accepted on 15 December 2026**, locally merged to `main` at `e73070d` and tagged `f7.2a-verified` (no push/publish); teach-back and any remote push/PR/publish remain separate and pending, and the F7.2a integration contract is [integration-guide.md](../contracts/integration-guide.md). F7.2b is **IMPLEMENTED, TESTED, AND LOCALLY VERIFIED** across `campusly-messaging` `88e8a87`, `CAMS` `7a61ced`, and `cams-h5` `cb83d0b`, with raw engine gates and live local E2E committed at `0a3e217` in [check-88e8a87.txt](../engineering/evidence/check-88e8a87.txt), [integration-88e8a87.txt](../engineering/evidence/integration-88e8a87.txt), and [e2e-f72b-88e8a87.txt](../engineering/evidence/e2e-f72b-88e8a87.txt), and bounded design in [core-h5-integration.md](../decisions/core-h5-integration.md): `make check` + `make verify` passed `95/95` in `327.114s` (plus `107/107` Python SDK, `23/23` fixture tests, `95/95` production checks, TS SDK sandbox `1/1` and `79/79` ESM + `79/79` CJS tests with `279/279` fixtures each), and the three-repository local E2E passed `30/30` checks with 12 screenshots and zero uncaught JavaScript exceptions or unexpected HTTP/console/network errors; Android `app-plus` device execution is explicitly deferred per owner direction while static cross-platform guardrails are `4/4` green; **accepted on 15 December 2026**, locally merged to `campusly-messaging` `main` at `681d21c`, and tagged `f7.2b-verified`; `CAMS` (`f7.2b/messaging-adapter`) and `cams-h5` (`f7.2b/messaging-sdk-integration`) remain on their verified task branches, and teach-back, Core/H5 base-branch merges, and any further remote push/PR/deploy remain separate and pending. F8 is **IMPLEMENTED, TESTED, AND LOCALLY VERIFIED** at `cd74a36` (`cd74a3656c672a5a7804318d7d84eb5a175f2a83`) on `f8/durable-event-consumption` (`make check` + `make verify` `102/102` in `416.970s`, `5/5` smoke checks, `134/134` Python SDK tests, `25/25` Python fixture tests with `executed=233 skipped_ts_only=75`, `95/95` production checks, TypeScript SDK sandbox `1/1` and `79/79` ESM + `79/79` CJS tests with `executed=279 skipped_python_only=29` and `SCHEMA_VERSION === 6`, and Go real-PostgreSQL 15 barrier suite `6.080s`), with raw outputs committed at `d9bb69c` in [check-cd74a36.txt](../engineering/evidence/check-cd74a36.txt), [integration-cd74a36.txt](../engineering/evidence/integration-cd74a36.txt), and [pg-storage-cd74a36.txt](../engineering/evidence/pg-storage-cd74a36.txt) and bounded claims in [F8.md](../engineering/evidence/F8.md); **owner acceptance, teach-back, and any remote push/PR/publish remain separate and pending**.
