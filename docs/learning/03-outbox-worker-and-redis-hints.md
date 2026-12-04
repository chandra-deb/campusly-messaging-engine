# Chapter 3 — The Message That Waited for the Broker

> **Field guide, Chapter 3.** Prerequisite: [Chapter 1, the group-lifecycle chapter](01-group-lifecycle-and-revocation.md) and [Chapter 2, the invitation and provisioning chapter](02-invitations-discovery-and-idempotent-provisioning.md). This chapter reads the F2.1 implementation at verified revision `3658167` (`3658167142096ea1793928100d16475d197c6a77`) and explains why the code has the shape it has, not merely what it does. Every source and test `file:line` reference in this chapter was checked against the tree at `3658167`; evidence-file citations were checked at `b36e1a3`, whose only changes over `3658167` are files under `docs/engineering/evidence/`.

## 1. The story: a send that outlives the broker

At `09:18:10` the Redis container stopped. Nobody noticed, because the API does not use Redis.

At `09:20:00.412` a human sent a message to a seminar room. The API locked the conversation row, appended `messages(seq=42)`, advanced `last_seq`, inserted one `outbox` row, and committed. It returned `200` at `09:20:00.418`. History was already durable. The only thing missing was a wake-up signal for a live subscriber.

A worker claimed the outbox row at `09:20:00.500`, tried to reach Redis, and failed. It released the row with a jittered retry delay. Its `/readyz` returned `503`, while the API's `/readyz` stayed `200`. At `09:26:00` Redis came back; the worker published a seven-field hint and marked the row. The subscriber that had been offline could recover everything from PostgreSQL history.

Now replay the same six minutes with the naive design: commit to PostgreSQL, then call `PUBLISH` inside the HTTP handler.

| Time | Naive handler | Consequence |
| --- | --- | --- |
| `09:20:00.412` | `Send` begins, locks the conversation row | Normal |
| `09:20:00.414` | Handler calls `PUBLISH` while the transaction is open | The conversation row lock is held across a Redis dial, `AUTH`, and response wait |
| `09:20:00.416` | Redis is down; the call blocks until its publish deadline | Every sender to that room queues behind a broker outage; a broker problem becomes a message-write problem |
| `09:20:02.416` | The handler gives up and returns `503` | The message may already be committed, so the caller is uncertain about a write that actually succeeded |
| Retry | The client retries with the same `client_key` | The duplicate message is prevented by idempotency, but the missed hint is not |
| Crash variant | The process dies after commit and before `PUBLISH` | The hint is silently lost; no durable record says it still needs sending |
| Publish-first variant | The handler publishes before commit and the transaction rolls back | Subscribers wake for a message that does not exist |

The failure is not "Redis was down." The failure is that **two durable systems were asked to agree inside one request**. PostgreSQL can commit a message and an outbox row atomically. Redis cannot join that transaction. Any design that tries to make them agree in the handler chooses between holding a database lock across network I/O, publishing a hint for a rollback, or dropping a hint on a crash.

F2.1 chooses a fourth option: make the hint **derivable** from a committed row and let a separate process do the retrying. PostgreSQL remains the source of truth. The hint is a transient "history may have advanced" signal. It is not the message, not an acknowledgement, not a delivery guarantee, and not a reason to delete the outbox row.

The design is recorded in [outbox-delivery.md:5-61](../decisions/outbox-delivery.md#L5-L61), the client and worker contract in [protocol.md:83-119](../contracts/protocol.md#L83-L119), and the verified behaviour in [F2.1.md:1-31](../engineering/evidence/F2.1.md#L1-L31).

The chapter has seven acts:

| Act | Question | Boundary |
| --- | --- | --- |
| I | Should the API ever talk to Redis? | A separate `messaging worker`; the API stays Redis-free |
| II | What does an outbox row mean? | Schema v4: one eligibility clock, six named checks, three partial indexes |
| III | Who owns a row while it is being published? | A short `READ COMMITTED` claim with `FOR UPDATE SKIP LOCKED`, committed before Redis I/O |
| IV | What stops a late worker from marking someone else's row? | Token-only fencing plus a local remaining-lease budget |
| V | What exactly crosses the broker boundary? | Seven metadata fields, authenticated Pub/Sub, least-privilege ACLs |
| VI | What happens when failure is long? | Capped per-row backoff, worker cooldown, three mark attempts, singleflight metrics, bounded drain |
| VII | What does a crash buy us? | At-least-once delivery, duplicate event IDs, out-of-order hints, canonical recovery from history |

## 2. Act I — Why the API must not know Redis exists

### 2.1 The outbox row is already in the transaction

F0 did not leave an empty table. Every message insert is accompanied by an outbox insert in the same transaction. `Send` locks the conversation, inserts the message, advances `last_seq`, and inserts the outbox row before committing ([messages.go:31-76](../../internal/storage/messages.go#L31-L76), with the outbox insert at [messages.go:72](../../internal/storage/messages.go#L72)). The original table already has the event identity, app, conversation, sequence, creation time, and optional publication time ([001_foundation.sql:26-32](../../migrations/001_foundation.sql#L26-L32)).

That single transaction is the most important existing invariant. A committed message always has exactly one durable outbox row; a rolled-back message never has one. The outbox row is not a queue item that can drift from the message. It is the message's own "this history position still needs a hint" flag, stored beside it.

The rows sat unpublished through F0 and F1 because nothing claimed them. F2.1 does not change `Send`. It adds a consumer for a table that already exists.

### 2.2 The worker is a separate process, not a goroutine in the API

The single static binary now has three entry points: the HTTP API, `messaging migrate`, and `messaging worker` ([main.go:348-388](../../cmd/messaging/main.go#L348-L388)). The worker mode is selected by the argument, and it changes the database pool defaults before any connection is opened ([main.go:353-357](../../cmd/messaging/main.go#L353-L357)). The worker uses a smaller pool of `4` open and `2` idle connections by default, because it claims one row at a time and also serves a small operational HTTP surface ([main.go:28-37](../../cmd/messaging/main.go#L28-L37), [main_test.go:405-416](../../cmd/messaging/main_test.go#L405-L416)). The API keeps its larger `16/4` defaults.

The separation is not cosmetic. Read `runWorker` ([main.go:267-346](../../cmd/messaging/main.go#L267-L346)) and then the API setup ([main.go:390-425](../../cmd/messaging/main.go#L390-L425)):

- The worker parses `APP_ID`, `DATABASE_URL`, and `REDIS_URL`; it never loads a token issuer or a public key ([main.go:121-173](../../cmd/messaging/main.go#L121-L173)). It has no JWT verification state because it serves no `/v1` route.
- The API loads the issuer, the app, and the public keys; it never parses `REDIS_URL` and never constructs a broker client ([main.go:390-416](../../cmd/messaging/main.go#L390-L416)).
- The worker checks schema compatibility before constructing the Redis client ([main.go:273-284](../../cmd/messaging/main.go#L273-L284)). A schema-mismatched worker fails with `unsupported_schema` before it can publish anything.
- The worker's only HTTP routes are `/healthz`, `/readyz`, and `/metrics` ([worker.go:385-410](../../internal/outbox/worker.go#L385-L410)). They are operational surfaces, not client API routes.

A Redis outage can therefore affect **hint latency** and **worker readiness**, but not message commits or history reads. The test stops Redis, sends a message, replays the same `client_key`, reads history, and observes the API's `/readyz` still at `200` ([integration.py:2298-2302](../../tests/integration.py#L2298-L2302)). That is the whole point of the boundary.

**Invariant W1.** The API process has no Redis client, no broker configuration, and no broker readiness dependency. A committed message and its outbox row are durable regardless of broker state. The worker binds every claim, mark, release, and statistic to one `APP_ID`; one worker cannot publish another application's events.

### 2.3 Why not a background goroutine inside the API?

A goroutine would share the API's process lifetime, its deployment, its database pool, and its failure domain. A broker stall could consume API connections; a worker crash would require restarting the API; a `SIGTERM` would have to drain both HTTP requests and outbox work under one deadline. Separating the process makes each concern independently scalable, restartable, and observable. It also makes the security boundary honest: the API image does not need the Redis password at all.

The cost is operational: the worker must be deployed, monitored, and kept alive separately. The chapter treats that as a feature. The backlog and oldest-age gauges exist precisely so that a missing worker is visible instead of silent ([worker.go:412-434](../../internal/outbox/worker.go#L412-L434)).

## 3. Act II — One eligibility clock and six named constraints

### 3.1 Four columns and one unified timestamp

Migration 004 adds four columns to `outbox` ([004_outbox_worker_lease.sql:1-5](../../migrations/004_outbox_worker_lease.sql#L1-L5)):

- `attempt_count bigint NOT NULL DEFAULT 0` — how many claims this row has had;
- `next_attempt_at timestamptz` — when the row becomes eligible again;
- `leased_until timestamptz` — when the current lease expires;
- `lease_token uuid` — the fencing identity of the current lease.

The key design decision is not the token. It is that **`next_attempt_at` and `leased_until` are not two independent clocks**. On an active lease, the migration requires `next_attempt_at = leased_until`. On a retry, `lease_token` and `leased_until` are `NULL` and `next_attempt_at` carries the future retry time. On a published row, `next_attempt_at` is `NULL`. There is exactly one time that answers "when may a worker touch this row?"

The backfill makes the existing F0/F1 backlog immediately eligible: unpublished rows get `LEAST(created_at, statement_timestamp())` ([004_outbox_worker_lease.sql:7-9](../../migrations/004_outbox_worker_lease.sql#L7-L9)). `LEAST` matters for a future-dated `created_at`: the row is due now rather than waiting for a clock that may be ahead of the database. Published rows are left with `next_attempt_at IS NULL`, which is the published state. Only after the backfill does the column acquire its `now()` default for new inserts ([004_outbox_worker_lease.sql:11-12](../../migrations/004_outbox_worker_lease.sql#L11-L12)).

### 3.2 The six named checks are a state machine in the schema

The six constraints are not decoration. Each one rules out a state that the worker would otherwise have to defend against at runtime.

| Constraint | What it forces | What it forbids |
| --- | --- | --- |
| `outbox_valid_identifiers` | `app COLLATE "C"` matches `^[A-Za-z0-9._-]{1,128}$`, `event_type COLLATE "C" = 'message.created.v1'`, `seq > 0` | A malformed app, an unknown event type, or a nonsensical sequence entering the channel grammar |
| `outbox_finite_timestamps` | `created_at` is finite and each nullable timestamp is finite when present | `infinity`, `-infinity`, or a non-finite value reaching ordering, leases, or age calculations |
| `outbox_attempt_count_nonnegative` | `attempt_count >= 0` | A negative attempt count corrupting backoff or lease recovery reporting |
| `outbox_published_next_attempt` | `(published_at IS NULL) = (next_attempt_at IS NOT NULL)` | A published row that is still eligible, or an unpublished row with no eligibility time |
| `outbox_lease_pair` | `(lease_token IS NULL) = (leased_until IS NULL)` | A token without an expiry, or an expiry without a token |
| `outbox_leased_state` | Either no token, or `published_at IS NULL AND attempt_count > 0 AND next_attempt_at = leased_until` | A lease on a published row, a lease with zero attempts, or two disagreeing clocks |

Read the SQL directly at [004_outbox_worker_lease.sql:13-34](../../migrations/004_outbox_worker_lease.sql#L13-L34). The last constraint is the one that makes the claim code simple: if a row has a token, its eligibility time **is** its lease expiry. The worker never has to ask "is this row due, or is it leased?" It asks only "is `next_attempt_at` due?" An expired lease is simply a row whose unified timestamp has come due again.

This is the answer to a design question that looks cosmetic but is not. Suppose the schema kept `next_attempt_at` and `leased_until` independent. A crash could leave `next_attempt_at` in the past and `leased_until` in the future. Is the row claimable? If yes, a second worker can claim a row whose first owner may still be publishing. If no, the row is invisible until the lease expires even though the retry clock says it is due. Either answer is a policy hidden in a comparison. The `outbox_leased_state` check removes the choice: an active lease has one timestamp, and that timestamp is both the retry time and the lease expiry.

### 3.3 Three partial indexes, three access paths

The migration creates three partial B-tree indexes ([004_outbox_worker_lease.sql:36-46](../../migrations/004_outbox_worker_lease.sql#L36-L46)):

- `outbox_unpublished_claim ON outbox (app, next_attempt_at, created_at, id) WHERE published_at IS NULL` — serves the claim. The claim's `WHERE app = $1 AND published_at IS NULL AND next_attempt_at <= statement_timestamp()` and its `ORDER BY next_attempt_at ASC, created_at ASC, id ASC` match the index prefix and order.
- `outbox_unpublished_age ON outbox (app, created_at) WHERE published_at IS NULL` — serves the oldest-unpublished-age statistic without scanning published history.
- `outbox_active_leases ON outbox (app, leased_until) WHERE published_at IS NULL AND lease_token IS NOT NULL` — serves active-lease inspection and the active-lease gauge.

All three are partial on `published_at IS NULL`. Published rows are history; the hot path should not grow with them. The exact definitions are asserted by the migration test ([integration.py:825-843](../../tests/integration.py#L825-L843)).

### 3.4 Migration 004 is registered like every other schema change

The migration is embedded, checksummed, and ordered with the first three ([migrate.go:40-64](../../migrations/migrate.go#L40-L64)). `newMigration` computes the SHA-256 of the exact bytes at registration ([migrate.go:66-78](../../migrations/migrate.go#L66-L78)). `Apply` opens one explicit `READ COMMITTED` transaction, takes `pg_advisory_xact_lock(385962741)`, bootstraps `schema_versions`, reads the existing rows, rejects a gap or unknown version, backfills a missing legacy checksum, applies only the missing migrations in order, and commits once ([migrate.go:87-176](../../migrations/migrate.go#L87-L176)). A failed 004 rolls back its columns, checks, indexes, and version row together.

`CheckCompatibility` is the runtime gate ([migrate.go:178-190](../../migrations/migrate.go#L178-L190)). `MinSupportedVersion = MaxSupportedVersion = 4` ([migrate.go:13-16](../../migrations/migrate.go#L13-L16)). A v3 process rejects a v4 database because its own maximum is 3; a v4 process rejects v1, v2, or v3 because its minimum is 4. The v3-to-v4 upgrade test proves the v4 gate against a populated v3 database and the lossless backfill ([integration.py:677-782](../../tests/integration.py#L677-L782)); the reverse direction is the v3 binary's own `MaxSupportedVersion = 3` rule recorded in the decision. The test also proves that running `migrate` twice is idempotent and that published rows keep `next_attempt_at IS NULL` while unpublished rows become immediately eligible ([integration.py:751-762](../../tests/integration.py#L751-L762)).

**Invariant W2.** Schema v4 makes outbox state explicit: exactly six named checks and three partial indexes; an unpublished row always has one eligibility time; an active lease has `next_attempt_at = leased_until`; a published row has `published_at` set and `next_attempt_at` clear. The migration is contiguous, checksum-pinned, atomic, and rejects older schemas at startup and on `/readyz`.

## 4. Act III — The claim transaction

### 4.1 One row, one short transaction

`ClaimOutboxEvent` is [outbox.go:38-82](../../internal/storage/outbox.go#L38-L82). It validates the app grammar and lease duration, opens an explicit `READ COMMITTED` transaction, runs one statement, scans the row, and commits ([outbox.go:38-47](../../internal/storage/outbox.go#L38-L47), [outbox.go:66-81](../../internal/storage/outbox.go#L66-L81)).

The statement is the heart of the chapter:

```sql
WITH candidate AS MATERIALIZED (
 SELECT id, (leased_until IS NOT NULL) AS lease_expired
 FROM outbox
 WHERE app=$1 AND published_at IS NULL AND next_attempt_at <= statement_timestamp()
 ORDER BY next_attempt_at ASC, created_at ASC, id ASC
 LIMIT 1
 FOR UPDATE SKIP LOCKED
)
UPDATE outbox o
SET lease_token = gen_random_uuid(),
    leased_until = statement_timestamp() + ($2 * interval '1 microsecond'),
    next_attempt_at = statement_timestamp() + ($2 * interval '1 microsecond'),
    attempt_count = CASE WHEN o.attempt_count < 9223372036854775807 THEN o.attempt_count + 1 ELSE o.attempt_count END
FROM candidate c
WHERE o.id = c.id AND o.app = $1 AND o.published_at IS NULL AND o.next_attempt_at <= statement_timestamp()
RETURNING o.id, o.event_type, o.app, o.conversation, o.seq, o.created_at, o.attempt_count, o.lease_token, c.lease_expired
```

at [outbox.go:49-64](../../internal/storage/outbox.go#L49-L64).

Four details carry the design:

1. **`MATERIALIZED` makes the single-evaluation intent explicit.** The CTE computes one candidate under `FOR UPDATE SKIP LOCKED`; the outer update touches that candidate. PostgreSQL refuses to inline a `FOR UPDATE` CTE anyway, but the explicit keyword documents the intent and avoids relying on a planner behaviour that could change.
2. **`SKIP LOCKED` turns contention into progress.** Worker A locks one due row; worker B skips it and takes the next. Neither waits for the other. A busy room does not block a quiet room, and a slow publish does not serialize the whole table.
3. **The order is deterministic.** `next_attempt_at ASC, created_at ASC, id ASC` matches the claim index. The UUID tie-breaker keeps equal timestamps deterministic, the same discipline Chapter 2 used for keyset pagination.
4. **The update re-checks eligibility.** The outer `WHERE` repeats `app`, `published_at IS NULL`, and `next_attempt_at <= statement_timestamp()`. Under `READ COMMITTED`, the row is re-evaluated after the lock; the repeated predicate is a defensive guard, not a second policy.

The increment saturates at the `int64` maximum instead of overflowing. That is not a realistic workload, but it is the kind of invariant a durable queue should not leave to chance.

### 4.2 The commit happens before Redis

The transaction commits at [outbox.go:78-81](../../internal/storage/outbox.go#L78-L81). Only after `Commit` returns does the worker see the event. There is no PostgreSQL transaction and no row lock held across the Redis dial, `AUTH`, `PUBLISH`, or reply read.

This is what the crash test proves physically. The test installs a `BEFORE UPDATE OF published_at` trigger that takes an advisory lock, sends a message, waits until the worker's mark is blocked on that trigger, kills the worker with `SIGKILL`, and then reads the row. The claim survives (`attempt_count = 1`, `lease_token IS NOT NULL`), but the mark does not (`published_at IS NULL`). A `SELECT ... FOR UPDATE NOWAIT` on the same row succeeds immediately, proving that the killed worker left no row lock ([integration.py:2355-2405](../../tests/integration.py#L2355-L2405)). The claim was committed in its own transaction before Redis was touched; the mark was a separate transaction that never committed.

### 4.3 Why only one row per claim?

A batch claim would reduce database round trips. It would also make every failure mode larger: one publish failure would have to decide which of N leases to release, one mark failure would have to preserve N tokens, and a crash would leave N rows leased for the same duration. F2.1 chooses one row per claim because it makes the boundary auditable: one lease, one publish, one mark, one release. Throughput is a deployment property, not a correctness property; a slow worker can be scaled by running more workers, and `SKIP LOCKED` makes that safe.

This is a deliberate scope choice, not a claim that batching is impossible. F3 is where throughput and latency get measured.

**Invariant W3.** A claim is one explicit `READ COMMITTED` transaction over at most one row, using `MATERIALIZED ... FOR UPDATE SKIP LOCKED`, ordered by `(next_attempt_at, created_at, id)`. It mints a fresh `lease_token`, sets `leased_until = next_attempt_at = statement_timestamp() + lease_duration`, increments `attempt_count` with saturation, and commits before any Redis I/O. No PostgreSQL row lock is ever held across the broker boundary.

## 5. Act IV — Token-only fencing and the delayed-commit race

### 5.1 The mark and release predicates

`MarkOutboxPublished` is [outbox.go:84-92](../../internal/storage/outbox.go#L84-L92):

```sql
UPDATE outbox
SET published_at = statement_timestamp(),
    leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = NULL
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3
```

`ReleaseOutboxForRetry` is [outbox.go:94-104](../../internal/storage/outbox.go#L94-L104):

```sql
UPDATE outbox
SET leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = statement_timestamp() + ($4 * interval '1 microsecond')
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3
```

Both go through `updateOutboxLease` ([outbox.go:106-130](../../internal/storage/outbox.go#L106-L130)), which validates the app, event ID, and token, opens an explicit `READ COMMITTED` transaction, executes the statement, checks `RowsAffected`, returns `ErrLeaseLost` on zero rows, and commits. The failure is terminal for that attempt: the worker does not retry the mark with the same token in a loop hoping the row reappears.

### 5.2 Why token fencing beats clock fencing

The obvious predicate would be `leased_until > statement_timestamp()`. It is wrong for a subtle reason.

Suppose worker A claims a row with a 15-second lease, starts a publish at `t+14.9s`, and the publish completes at `t+15.1s`. No other worker has claimed the row. The hint was accepted by Redis. A strict clock predicate sees `leased_until` in the past and refuses the mark. The row stays unpublished until its lease expires and another worker republishes it. The subscriber receives a duplicate for no safety benefit: the original publish succeeded and no one else owned the row.

The token predicate accepts that mark because A's `lease_token` is still the row's current token. If another worker had reclaimed the row, the reclaim would have minted a new token; A's late update would match zero rows and return `ErrLeaseLost`. The token is the ownership fact; the clock is only a scheduling hint.

This does not mean the clock is irrelevant. The worker also keeps a local monotonic deadline and caps the publish budget to the remaining lease ([worker.go:216-241](../../internal/outbox/worker.go#L216-L241)). The token protects the **database write**; the budget protects the **network operation**. They are different mechanisms for different failure windows.

### 5.3 The remaining-lease publish budget

The claim start is recorded before the database call, because the database may start the lease before the claim response reaches the worker ([worker.go:172-177](../../internal/outbox/worker.go#L172-L177)). Later, `dispatch` computes:

```go
remaining := w.cfg.LeaseDuration - w.now().Sub(claimStart)
if remaining <= 0 || parent.Err() != nil {
    w.release(opCtx, ev, 0)
    return publishSkipped
}
pubBudget := w.cfg.PublishTimeout
if remaining < pubBudget {
    pubBudget = remaining
}
```

at [worker.go:232-241](../../internal/outbox/worker.go#L232-L241). The publish context is then `min(publish_timeout, remaining_lease)`. Dial, TLS, `AUTH`, the command, the reply read, and the single stale-socket retry all share that budget. A publish cannot start outside the lease window, and a publish that starts inside it cannot run past the lease by more than the deadline's scheduling granularity.

The unit test pins the arithmetic: a 2-second lease, a 1-second publish timeout, and a claim start 1.7 seconds ago leave 300 milliseconds, so the publish deadline is 300 milliseconds, not 1 second ([worker_test.go:619-645](../../internal/outbox/worker_test.go#L619-L645)).

### 5.4 The explicit transaction and the autocommit race

`updateOutboxLease` calls `BeginTx` explicitly, even though each function runs one `UPDATE` ([outbox.go:110-116](../../internal/storage/outbox.go#L110-L116)). The comment says why:

> The worker must explicitly commit after the UPDATE returns, so a process exit during a blocked UPDATE leaves an uncommitted transaction.

In PostgreSQL extended-query autocommit mode, the driver sends `Bind`, `Execute`, and `Sync` together and then reads the result. If the `UPDATE` is blocked on a row lock when the worker exits, times out, or cancels its context, PostgreSQL does not guarantee rollback: once the lock clears, the server can finish executing the `UPDATE` and commit on the already-buffered `Sync` before noticing EOF while writing `CommandComplete`. With an explicit `BeginTx`, `COMMIT` is not sent until `UPDATE` returns to the worker, so any exit, timeout, or failure before `Commit()` leaves an uncommitted transaction that PostgreSQL rolls back (and pins `READ COMMITTED` regardless of server defaults). Any residual failure after `COMMIT` is written to the wire is still safe because the mark is token-fenced: a retry either sees the row already published and returns `ErrLeaseLost`, or sees the row unpublished and applies the update once; if it stays uncommitted, lease expiry recovers it. The worker avoids the autocommit delayed-commit race while keeping lost `COMMIT` replies safe through token fencing.

The decision record states the same argument at [outbox-delivery.md:19](../decisions/outbox-delivery.md#L19).

**Invariant W4.** Every mark and release requires `id`, `app`, `published_at IS NULL`, and the exact `lease_token`; zero affected rows is `ErrLeaseLost`, which never mutates the row. Fencing is token-only, not clock-based. The worker refuses to start a publish after its local lease deadline and caps the publish context to `min(publish_timeout, remaining_lease)`. Every mutation uses an explicit `READ COMMITTED` transaction so `COMMIT` follows the statement rather than racing it.

## 6. Act V — The hint is not the message

### 6.1 Seven fields, no content

Hint v1 is a Go struct with exactly seven fields ([hint.go:26-34](../../internal/broker/hint.go#L26-L34)):

```json
{"schema_version":1,"event_id":"<uuid>","event_type":"message.created.v1","app":"<app>","conversation_id":"<uuid>","seq":1,"created_at":"2026-12-04T12:00:00.123456Z"}
```

`EncodeHint` validates the channel, the event ID, the event type, a positive sequence, a non-zero timestamp, and a UTC year in `0000..9999`, then lowercases the UUIDs and formats the timestamp as `2006-01-02T15:04:05.000000Z` ([hint.go:43-57](../../internal/broker/hint.go#L43-L57)). `Channel` validates the app grammar and UUID and lowercases the conversation ID ([hint.go:36-41](../../internal/broker/hint.go#L36-L41)).

What is deliberately absent is as important as what is present:

- no message text;
- no sender;
- no message ID;
- no `client_key`;
- no `lease_token`;
- no `attempt_count`;
- no mention list.

`event_id` is the **outbox row's** UUID, not the message's UUID. That is why the hint's `(conversation_id, seq)` pair, not `event_id`, identifies the canonical message. The subscriber uses the hint to know which conversation may have advanced, then fetches history through the ordinary authorized endpoint. The `seq` is a JSON integer (`int64`); a future TypeScript consumer must not parse it as a JavaScript number without accounting for the `2^53 - 1` safe-integer ceiling ([outbox-delivery.md:39](../decisions/outbox-delivery.md#L39)).

The test asserts the exact key set and checks that the body, message ID, sender, client key, lease token, and attempt count never appear in the raw payload ([integration.py:2251-2264](../../tests/integration.py#L2251-L2264)). The worker log test goes further: the app, room, event ID, message body, client key, and all three database/Redis passwords must not appear in `/metrics` or container logs ([integration.py:2275-2284](../../tests/integration.py#L2275-L2284)). The boundary is metadata-only routing, not content delivery.

### 6.2 Zero subscribers is success

Redis `PUBLISH` returns an integer: the number of clients that received the message. Zero is a normal result. It means the broker accepted the command and no client was subscribed at that instant.

The worker treats zero as success. It increments `messaging_outbox_zero_subscriber_publishes_total` and marks the row ([worker.go:251-256](../../internal/outbox/worker.go#L251-L256)). It does not wait for a subscriber, and it does not retry until someone subscribes. Retrying on zero would pin the backlog forever: a quiet room with no live subscriber would accumulate unpublished rows, and the oldest-age gauge would grow without bound. The hint is a wake-up signal, not a message delivery. A subscriber that was absent will recover through history later.

The decision record states the rule at [outbox-delivery.md:23](../decisions/outbox-delivery.md#L23), and the integration test proves a zero-subscriber publish marks the row with `attempt_count = 1` and clears all lease fields ([integration.py:2225-2237](../../tests/integration.py#L2225-L2237)).

### 6.3 A zero-dependency RESP2 client

`internal/broker` is a small stdlib client behind a three-method `Publisher` interface: `Publish`, `Ping`, and `Close` ([redis.go:21-25](../../internal/broker/redis.go#L21-L25)). It is not a general Redis client. It knows the commands the worker needs and nothing else.

The URL parser is deliberately strict ([redis.go:78-109](../../internal/broker/redis.go#L78-L109), normalization at [redis.go:111-133](../../internal/broker/redis.go#L111-L133)):

- schemes are `redis` and `rediss` only;
- a password is mandatory; an ACL username is optional;
- the database path may be `""`, `"/"`, or `"/0"` because Pub/Sub ignores logical database selection;
- query strings, fragments, and opaque URLs are rejected;
- IPv6 literals must be bracketed;
- CR, LF, and NUL in the username or password are rejected, and the host rejects whitespace and URL delimiters.

`rediss` sets a minimum TLS version of 1.2 and derives the server name from the host if the caller did not supply one ([redis.go:148-170](../../internal/broker/redis.go#L148-L170)).

The wire format is RESP2, written as binary-safe bulk strings ([redis.go:253-265](../../internal/broker/redis.go#L253-L265)). Replies are bounded: a line is at most 4096 bytes plus CRLF, a bulk string is at most 65536 bytes, and every bulk read must end in CRLF ([redis.go:244-245](../../internal/broker/redis.go#L244-L245), [redis.go:267-315](../../internal/broker/redis.go#L267-L315)). A server error with `NOAUTH` or `WRONGPASS` becomes `ErrAuth`; `NOPERM` becomes `ErrPermission`; anything else becomes `ErrBroker` without the raw server text ([redis.go:279-291](../../internal/broker/redis.go#L279-L291)).

The pool is intentionally small. Idle sockets are reused LIFO, a socket older than `MaxIdleAge` is closed, and the default is two idle sockets for one minute ([redis.go:180-242](../../internal/broker/redis.go#L180-L242)). `exchange` owns a socket exclusively for its deadline, optional `AUTH`, command, and reply; it requires the `AUTH` reply to be exactly `+OK` and the socket buffer to be empty before the command ([redis.go:340-374](../../internal/broker/redis.go#L340-L374)). `execute` discards the socket on any error, timeout, or cancellation. It retries exactly once, with a fresh dial, only when the socket was reused and the error is in the stale-socket class: EOF, unexpected EOF, closed connection, broken pipe, connection reset, or a non-timeout read/write network error ([redis.go:376-404](../../internal/broker/redis.go#L376-L404)). The comment is explicit that a lost reply can yield a duplicate hint and that the durable event ID is stable.

`Publish` re-validates the channel after parsing it, so a caller cannot smuggle a non-canonical channel into the command ([redis.go:406-414](../../internal/broker/redis.go#L406-L414)). `Ping` expects `PONG` ([redis.go:416-419](../../internal/broker/redis.go#L416-L419)).

### 6.4 The Compose lab hardens Redis and keeps the password out of `argv`

The Redis service is pinned by digest, runs as `999:1000`, is `read_only`, drops all capabilities, sets `no-new-privileges`, mounts a 16 MiB `tmpfs` at `/data`, and publishes no host port ([compose.yaml:28-57](../../compose.yaml#L28-L57)). Its configuration is delivered on stdin, so the password is expanded inside the container shell rather than appearing in `argv` ([compose.yaml:41-52](../../compose.yaml#L41-L52)):

```text
save ""
appendonly no
protected-mode yes
user default off
user worker on >$REDIS_PASSWORD &messaging:v1:app:demo:conv:* -@all +ping +publish
user testsub on >$REDIS_TEST_PASSWORD &messaging:v1:app:*:conv:* -@all +ping +publish +subscribe +unsubscribe
```

`default off` means unauthenticated commands fail with `NOAUTH`. The `worker` user can `PING` and `PUBLISH` only to channels matching the local `demo` app's conversation pattern. It cannot subscribe, and it cannot publish to another app's channel. The `testsub` user is broader on purpose: it is the verifier/drill subscriber, not the worker identity. A deployed app substitutes its own name in the pattern; the claim and the ACL are both app-bound, and the worker rejects a claimed event whose app differs from its configured `APP_ID`, so a mismatch fails closed.

The health check authenticates as `worker` and expects exactly `PONG` ([compose.yaml:53-57](../../compose.yaml#L53-L57)). The worker's `REDIS_URL` uses the `worker` username and the generated password ([compose.yaml:79-94](../../compose.yaml#L79-L94)). The engine's database URL includes `connect_timeout=5` ([compose.yaml:11-12](../../compose.yaml#L11-L12)), so a cold start cannot hang forever on an unreachable database.

`scripts/prepare.sh` generates four independent 24-byte random secrets rendered as hex with `umask 077`, writes them to `.local/dev.env` with mode `600`, backfills the Redis variables for an existing development environment, and builds a static Linux binary ([prepare.sh:1-32](../../scripts/prepare.sh#L1-L32)). The Redis password exists in the API container's environment only if someone adds it; the API service definition does not.

**Invariant W5.** The broker boundary is authenticated Pub/Sub with a mandatory password, TLS 1.2 or newer for `rediss`, a canonical app-bound channel grammar, and a seven-field metadata-only Hint v1. `PUBLISH` returning `0` is accepted and marked. The lab Redis runs non-root, read-only, without a host port, with `default off` and a least-privilege `worker` ACL. No message text, sender, message ID, client key, lease token, password, or URL enters a hint, metric label, or log record.

## 7. Act VI — Bounded failure and bounded operations

### 7.1 Continuous retry with equal jitter and a worker-level cooldown

When `PUBLISH` fails, the worker releases the row with `RetryDelay(event.AttemptCount)` ([worker.go:245-250](../../internal/outbox/worker.go#L245-L250)). The delay is computed by `RetryDelay`, `doubleLimit`, and `jitter` ([worker.go:134-153](../../internal/outbox/worker.go#L134-L153)):

- the cap starts at `retry_base` (default `500ms`);
- each subsequent attempt doubles the cap until `retry_max` (default `30s`);
- the doubling is clamped so it cannot overflow;
- the actual delay is uniform in `[cap/2, cap]` through equal jitter.

The attempt count was incremented at claim time, so the first failed publish has `attempt_count = 1` and uses the base cap. There is no maximum-attempt drop and no dead-letter table. A durable event is never discarded because the broker was unavailable; it waits, and the backlog and oldest-age gauges expose the wait.

A per-row delay is not enough during a broad outage. If a thousand rows are released at once, a worker would wake, claim, fail, and write a release for each row in a tight loop. The worker therefore also keeps a **worker-level cooldown** after a failed publish ([worker.go:193-203](../../internal/outbox/worker.go#L193-L203)): the first failure sleeps a jittered `broker_cooldown_base` (`250ms`, so `125ms..250ms`), each subsequent failure doubles the cap up to `broker_cooldown_max` (`2s`), and a successful publish resets the cooldown to zero. The cooldown is jittered for the same reason the per-row delay is: a fleet of workers should not retry in lockstep.

The decision record summarizes the policy at [outbox-delivery.md:25](../decisions/outbox-delivery.md#L25). The unit test drives three failures and two successes and checks the release delays, cooldown floors, and counters ([worker_test.go:249-286](../../internal/outbox/worker_test.go#L249-L286)).

### 7.2 Three mark attempts, never a second publish

The dangerous window is after `PUBLISH` succeeds and before `MarkOutboxPublished` commits. The worker has already sent the hint. If the mark fails transiently, the row still has `published_at IS NULL`. The naive reaction — treat the mark failure like a publish failure and release the row — is safe for at-least-once delivery, but it turns every transient database blip into a guaranteed duplicate publish.

F2.1 instead retries **only the mark**, at most three attempts total: one initial call plus two jittered retries with 50 ms and 150 ms limits ([worker.go:294-318](../../internal/outbox/worker.go#L294-L318)). It never calls `PUBLISH` again inside that window. The retries are limited to errors classified as transient: bad connections, closed connections, network/timeout categories, SQLSTATE classes `08` and `40`, `55P03`, `57P01`, `57P02`, `57P03`, and `53300` ([worker.go:276-292](../../internal/outbox/worker.go#L276-L292)). A `23514` check violation, an unknown error, or an `ErrLeaseLost` is terminal immediately. If all three attempts fail, the worker records a mark error and leaves the lease to expire; another worker will reclaim the row and republish it. That is the at-least-once fallback, not a hidden exactly-once claim.

The unit test enumerates the cases: `lost` marks once and counts a conflict; `retry` marks three times and succeeds; `persistent` marks three times and fails; `permanent` and `unknown` mark once and fail ([worker_test.go:204-236](../../internal/outbox/worker_test.go#L204-L236)). The integration crash test then exercises the real database path with a blocked mark and `SIGKILL`.

### 7.3 Invalid events get a fixed five-minute backoff

A local Hint v1 encoding failure is deterministic: the event metadata is malformed, so retrying immediately will produce the same failure. The worker increments `messaging_outbox_invalid_events_total`, logs a low-cardinality `invalid_event` category, and releases the row with a fixed `5m` delay ([worker.go:225-231](../../internal/outbox/worker.go#L225-L231)). It does not publish a malformed payload, spin on the row, or delete it. The fixed delay is a defensive parking lot, not a dead-letter queue: the row remains durable, visible in the backlog, and eligible again after five minutes. The same branch catches an event whose app does not match the worker's configured app, which should be impossible because the claim is app-bound.

### 7.4 Singleflight `/metrics` and the post-unlock timer

A Prometheus scrape is cheap to start and easy to storm. If every scrape ran its own three-subquery statistics statement, a scrape loop could multiply database load during an incident. The worker coalesces overlapping scrapes:

- `stats` checks the caller's context, takes `statsMu`, and either joins the current `inflight` read or creates one and starts a goroutine ([worker.go:341-363](../../internal/outbox/worker.go#L341-L363)).
- The shared query uses `context.Background()` with `StatsTimeout`, not the first caller's request context, so a disconnected first caller does not cancel work that other callers are waiting for ([worker.go:350-361](../../internal/outbox/worker.go#L350-L361)).
- When the query finishes, the goroutine clears `inflight` and closes the shared `done` channel under the mutex ([worker.go:354-360](../../internal/outbox/worker.go#L354-L360)).
- Each caller waits on its own context, the shared `done`, or a timer of `StatsTimeout + 50ms` ([worker.go:367-376](../../internal/outbox/worker.go#L367-L376)).

The `+50ms` margin is the subtle part. It gives the shared query's own `StatsTimeout` a small scheduling window to finish and record `storageFailure` before the caller's timer fires. In the normal timeout case, the caller returns the query's error and the 503 is accompanied by a counted storage error. If the database driver ignores cancellation and never returns, the caller still returns `context.DeadlineExceeded` at roughly `StatsTimeout + 50ms`; the handler maps it to `503 {"error":"storage_unavailable"}` ([worker.go:397-405](../../internal/outbox/worker.go#L397-L405)). A hung driver cannot hold scrape handlers open indefinitely.

The timer starts **after** the singleflight lock is released, not before it. That is the fix recorded at `3658167` ("Bound stats caller wait with post-unlock timer instead of pre-lock WithTimeout"). If the timer covered the lock wait, a caller blocked behind the mutex could consume its budget before it even joined the query, and the caller's deadline could race the shared query's own deadline in a way that makes the 503 cause ambiguous. Starting the timer after the join decision gives every caller the same full window.

`OutboxStats` is one statement with three scalar subqueries ([outbox.go:132-152](../../internal/storage/outbox.go#L132-L152)): backlog, oldest unpublished age, and active leases. One statement means one MVCC snapshot, so the three numbers are internally consistent even while rows are being claimed and marked. The age is clamped with `GREATEST(interval '0 seconds', ...)` and again in Go, so a future-dated row reports `0` rather than a negative age ([outbox.go:138-150](../../internal/storage/outbox.go#L138-L150)). The test seeds a future-dated row, observes `backlog = 1` and `oldest_unpublished_age_seconds = 0`, and confirms the worker does not claim it ([integration.py:2782-2801](../../tests/integration.py#L2782-L2801)).

The complete label-free inventory is exactly these 17 families ([worker.go:412-434](../../internal/outbox/worker.go#L412-L434), asserted at [integration.py:75-85](../../tests/integration.py#L75-L85)):

| Type | Exact name | Meaning |
| --- | --- | --- |
| Gauge | `messaging_outbox_backlog` | Unpublished outbox events for the app. |
| Gauge | `messaging_outbox_oldest_unpublished_age_seconds` | Age of the oldest unpublished event, clamped at zero. |
| Gauge | `messaging_outbox_active_leases` | Unpublished events with a live lease. |
| Counter | `messaging_outbox_claims_total` | Successful claims. |
| Counter | `messaging_outbox_publish_attempts_total` | Calls to publish a hint. |
| Counter | `messaging_outbox_publish_success_total` | Hints accepted by the broker. |
| Counter | `messaging_outbox_publish_errors_total` | Failed hint publications. |
| Counter | `messaging_outbox_zero_subscriber_publishes_total` | Hints accepted with zero subscribers. |
| Counter | `messaging_outbox_published_total` | Events marked published. |
| Counter | `messaging_outbox_retries_scheduled_total` | Events released with a positive retry delay. |
| Counter | `messaging_outbox_lease_recoveries_total` | Claims that recovered an expired lease. |
| Counter | `messaging_outbox_mark_conflicts_total` | Marks or releases rejected after lease loss. |
| Counter | `messaging_outbox_claim_errors_total` | Failed claim operations. |
| Counter | `messaging_outbox_mark_errors_total` | Failed marks after the bounded attempts. |
| Counter | `messaging_outbox_retry_errors_total` | Failed retry releases. |
| Counter | `messaging_outbox_storage_errors_total` | Failed outbox storage operations. |
| Counter | `messaging_outbox_invalid_events_total` | Claimed events with invalid hint metadata. |

Every family is label-free. No app, conversation, event, error string, or credential becomes a label; the app binding lives in the worker process, not in the metric name.

The singleflight tests are unusually direct: nine concurrent scrapes share one query, a cancelled first caller returns promptly, the remaining callers all get the same result, and a stats error produces `503` with no database text ([worker_test.go:526-592](../../internal/outbox/worker_test.go#L526-L592)). A separate test makes the driver hang and asserts the caller returns in under a second at a 50 ms stats timeout ([worker_test.go:603-617](../../internal/outbox/worker_test.go#L603-L617)).

### 7.5 Readiness and drain

`/healthz` is process liveness only. `/readyz` is stricter: it returns `200` only when the process is not draining, the schema compatibility check passes, and an authenticated Redis `PING` succeeds, all under a one-second context ([worker.go:388-396](../../internal/outbox/worker.go#L388-L396)). A Redis outage therefore makes the worker unready even though it remains alive and keeps retrying. That is the correct signal: the worker cannot currently publish, but it has not crashed.

`/metrics` returns `503` on a statistics error rather than rendering zeros. A monitoring system must distinguish "no backlog" from "I could not ask the database." The `Cache-Control: no-store` header is applied to all three routes ([worker.go:406-409](../../internal/outbox/worker.go#L406-L409)), matching the API's no-store discipline.

On shutdown, `runWorker` cancels the worker loop first, waits for it to drain within `DrainTimeout + 1s`, then shuts down the HTTP server with a 2-second bound ([main.go:315-331](../../cmd/messaging/main.go#L315-L331)). The worker loop stops claiming when its context is cancelled ([worker.go:168-206](../../internal/outbox/worker.go#L168-L206)). `dispatch` uses `context.WithoutCancel(parent)` with the `DrainTimeout`, so an in-flight publish is not killed the instant `SIGTERM` arrives; it is allowed to finish within the drain budget ([worker.go:216-224](../../internal/outbox/worker.go#L216-L224)). If the parent was already cancelled before publish, or the lease window has closed, the worker releases the row with a zero delay so another worker can take it.

The Compose worker declares `stop_grace_period: 12s` ([compose.yaml:79-82](../../compose.yaml#L79-L82)), leaving room for the `8s` drain, the `1s` wait margin, and the `2s` HTTP shutdown. The integration test stops the worker with `docker stop -t 12` and asserts exit status `0` ([integration.py:2668-2679](../../tests/integration.py#L2668-L2679)).

**Invariant W6.** Failure is continuous but bounded: per-row capped equal-jitter backoff, a worker-level cooldown, a fixed `5m` invalid-event backoff, and at most three token-fenced mark attempts without a second publish. `/metrics` coalesces concurrent scrapes into one bounded MVCC snapshot and bounds every caller with `StatsTimeout + 50ms`; a statistics failure is `503`, not zero. Shutdown stops claims, drains in-flight work within `8s`, and fits inside Compose's `12s` grace.

## 8. Act VII — Crash after publish, duplicates, and order

### 8.1 The window is real and unavoidable

There is no atomic transaction spanning Redis and PostgreSQL. Between a successful `PUBLISH` and a committed mark, the process can die, the network can partition, the database can fail, or the mark can be blocked past its deadline. F2.1 chooses the safe side of that window: the row remains unpublished, the lease expires, and another worker republishes the identical `event_id`.

This is **at-least-once** delivery. It is not exactly-once. The hint can be delivered twice; the canonical message is still one row in `messages`. A consumer must deduplicate by `event_id` and must not treat the hint as the message.

### 8.2 The `SIGKILL` proof

The integration test is worth reading as a sequence of observations, not just an assertion ([integration.py:2355-2430](../../tests/integration.py#L2355-L2430)):

1. A `BEFORE UPDATE OF published_at` trigger is installed on `outbox`, gated on an advisory lock and conditioned on the transition from unpublished to published for the test app and room ([integration.py:2360-2366](../../tests/integration.py#L2360-L2366)).
2. A live Redis subscriber is attached to the exact channel ([integration.py:2364](../../tests/integration.py#L2364)).
3. A worker with a 2-second lease, 1-second publish timeout, 5-second mark timeout, 7-second drain, and 50 ms poll interval starts ([integration.py:2367-2371](../../tests/integration.py#L2367-L2371)).
4. The message is sent, the hint arrives, and the worker's mark is observed blocked on the advisory gate by a `pg_stat_activity` query that requires `wait_event = 'advisory'`, the gate PID in `pg_blocking_pids`, and `query LIKE 'UPDATE outbox%'` ([integration.py:2372-2383](../../tests/integration.py#L2372-L2383), [integration.py:2209-2218](../../tests/integration.py#L2209-L2218)).
5. The worker is killed with `SIGKILL`; the test also terminates the backend if it is still present and waits for it to disappear ([integration.py:2384-2394](../../tests/integration.py#L2384-L2394)).
6. After the gate is released, the row is still unpublished with `attempt_count = 1` and an active lease; `SELECT ... FOR UPDATE NOWAIT` succeeds immediately, proving no row lock survived ([integration.py:2395-2405](../../tests/integration.py#L2395-L2405)).
7. A replacement worker with the same 2-second lease reclaims the row after expiry, republishes a hint with the identical `event_id`, and marks it published with `attempt_count = 2`; `messaging_outbox_lease_recoveries_total` increments ([integration.py:2406-2429](../../tests/integration.py#L2406-L2429)).
8. Canonical history contains exactly one message ([integration.py:2430](../../tests/integration.py#L2430)).

Step 6 is the proof that the claim transaction committed before Redis. The killed worker's claim survived; its mark did not. The replacement's duplicate hint is the intended cost of that separation.

### 8.3 Two workers, twenty hints, no lost event

The other half of the concurrency story is exclusivity under contention. The test parks a row, simulates an active lease directly in SQL, observes `messaging_outbox_active_leases = 1` and `messaging_outbox_backlog = 1` on `/metrics`, replaces the token to isolate token-only fencing, and proves both stale-token `UPDATE` shapes affect zero rows ([integration.py:2432-2531](../../tests/integration.py#L2432-L2531)). It then releases 20 messages across two rooms and starts two workers with a 20 ms poll interval. The subscribers receive 20 distinct Hint v1 events; each room's sequences are exactly `1..10`; the sum of the two workers' `messaging_outbox_published_total` is `20`; and both backlogs reach zero ([integration.py:2533-2593](../../tests/integration.py#L2533-L2593)).

The test does **not** assert hint order. That is deliberate. Two workers claiming with `SKIP LOCKED` can publish sequence 5 before sequence 4. The canonical order is `messages(seq)`, read through `GET /v1/conversations/{id}/messages?after=<cursor>`. The hint's job is to say "fetch that conversation"; it is not an ordered stream.

### 8.4 What F2.2 must add

F2.2 is **PROPOSED**, not implemented in this checkout. Its contract already states the consumer discipline ([protocol.md:121-123](../contracts/protocol.md#L121-L123)):

- one scoped socket subscription per authorized `(app, conversation)`;
- a short-lived credential in the first frame over TLS, never in a URL;
- bounded admission, first-frame size, and first-frame time;
- token scope, expiry, and membership checks before ready;
- revalidation on dispatch, with revocation coordinated against in-flight frames;
- bounded write queues and deadlines; overflow closes the socket and requires history sync;
- duplicate and out-of-order hints are normal; the client buffers, deduplicates by `event_id`, fetches history, and advances a durable cursor;
- a disconnected subscriber misses hints permanently and must recover through history.

F2.1 does not admit sockets, perform a handshake, expire a subscription, fan out history, or acknowledge a durable consumer. It provides the hint and the invariants a future consumer can rely on. That line must stay sharp in any acceptance discussion.

### 8.5 Why duplicates are cheaper than silence

A duplicate hint costs a subscriber one extra history fetch and one deduplication check. A lost hint costs a subscriber the entire message until it polls or reconnects. For a notification system whose source of truth is durable history, duplicates are the cheaper failure. The design deliberately chooses the failure that is recoverable without a human.

That choice has a boundary: a consumer that treats a hint as the message, or that assumes hints arrive once and in order, will be wrong. The contract says so, and the tests are written to keep it true.

**Invariant W7.** Delivery is at-least-once. A crash or lost reply between `PUBLISH` and the mark leaves the row unpublished; after lease expiry another worker republishes the identical `event_id`. Concurrent `SKIP LOCKED` claims may publish hints out of room `seq` order. Consumers must deduplicate by `event_id`, tolerate out-of-order hints, and recover canonical order and missing hints from PostgreSQL history. F2.1 claims neither exactly-once delivery nor cross-worker ordering.

## 9. The invariants, stated exactly

| ID | Invariant | Primary enforcement |
| --- | --- | --- |
| W1 | The API is Redis-free; a committed message and outbox row survive any broker state. One worker is app-bound and cannot publish another app's events. | [main.go:348-416](../../cmd/messaging/main.go#L348-L416), [outbox.go:38-64](../../internal/storage/outbox.go#L38-L64) |
| W2 | Schema v4 has one eligibility clock, six named checks, and three partial indexes; published rows are clear, leased rows have `next_attempt_at = leased_until`, and the migration is checksum-pinned and atomic. | [004:1-46](../../migrations/004_outbox_worker_lease.sql#L1-L46), [migrate.go:13-16](../../migrations/migrate.go#L13-L16), [migrate.go:87-190](../../migrations/migrate.go#L87-L190) |
| W3 | A claim is one short `READ COMMITTED` transaction over one row with `MATERIALIZED ... FOR UPDATE SKIP LOCKED`; it mints a token and commits before Redis I/O. | [outbox.go:38-82](../../internal/storage/outbox.go#L38-L82) |
| W4 | Mark and release are token-fenced (`published_at IS NULL AND lease_token = $3`) and run in explicit `READ COMMITTED` transactions; zero rows is `ErrLeaseLost`. Publish runs outside any transaction and is capped to the remaining lease. | [outbox.go:84-130](../../internal/storage/outbox.go#L84-L130), [worker.go:216-244](../../internal/outbox/worker.go#L216-L244) |
| W5 | Hint v1 is exactly seven metadata fields; zero-subscriber `PUBLISH` is success; the broker is authenticated, app-bound, TLS-capable, and least-privilege; no content or secret enters hints, metrics, or logs. | [hint.go:26-57](../../internal/broker/hint.go#L26-L57), [redis.go:376-419](../../internal/broker/redis.go#L376-L419), [compose.yaml:28-94](../../compose.yaml#L28-L94) |
| W6 | Retry is continuous but capped; mark is at most three token-fenced attempts without republish; `/metrics` is a singleflight MVCC snapshot with a `StatsTimeout + 50ms` caller bound; drain is `8s` inside a `12s` grace. | [worker.go:134-153](../../internal/outbox/worker.go#L134-L153), [worker.go:294-377](../../internal/outbox/worker.go#L294-L377), [main.go:315-345](../../cmd/messaging/main.go#L315-L345) |
| W7 | Delivery is at-least-once. Duplicate `event_id` values and out-of-order hints are expected; canonical order and missed hints recover from PostgreSQL history. | [worker.go:1-3](../../internal/outbox/worker.go#L1-L3), [integration.py:2355-2593](../../tests/integration.py#L2355-L2593) |
| W8 | Schema v4 is contiguous and checksum-pinned; v3 to v4 is lossless and idempotent; v4 processes reject v1–v3 and v3 processes reject v4; there is no destructive down migration. | [migrate.go:178-190](../../migrations/migrate.go#L178-L190), [integration.py:677-843](../../tests/integration.py#L677-L843) |

## 10. Four diagrams

### 10.1 Diagram 1 — the F2.1 trust boundaries

This is the deployment shape. The API and the worker share PostgreSQL, but in F2.1 only the worker crosses into Redis. The future subscriber is shown as a proposed F2.2 component that will also read from Redis.

```mermaid
flowchart LR
    C["Clients: human, agent, service"] --> API["HTTP API: no Redis client"]
    API -->|"one transaction"| DB[("PostgreSQL 15.16: messages and outbox")]
    W["messaging worker subcommand"] -->|"claim, mark, retry, stats"| DB
    W -->|"PUBLISH Hint v1"| R["Redis 8.6.1: authenticated Pub Sub"]
    R -.->|"live hints"| S["Future F2.2 subscribers: PROPOSED"]
    S -.->|"fetch canonical history"| API
    O["Operators"] -->|"healthz, readyz, metrics"| W
    subgraph BOUNDARY["Trust boundary: API never dials Redis"]
        API
        DB
    end
```

Read the arrows, not the boxes. The top client path never reaches Redis. The worker's database arrows are short transactions; its Redis arrow is outside every transaction. The subscriber's dotted arrow goes back to the API for the body, because the hint contains no body.

### 10.2 Diagram 2 — the outbox row state machine

The stored states are `Pending`, `Leased`, and `Published`; `RetryBackoff`, `LeaseExpired`, and `InvalidBackoff` are scheduling states represented by `next_attempt_at`. An expired lease is not a separate row state; it is a `Pending` row whose unified timestamp has come due.

```mermaid
stateDiagram-v2
    state "Pending: next_attempt_at due" as Pending
    state "Leased: token T, next_attempt_at equals leased_until" as Leased
    state "Published: published_at set, lease clear, next_attempt_at null" as Published
    state "RetryBackoff: next_attempt_at in the future" as RetryBackoff
    state "LeaseExpired: next_attempt_at due again" as LeaseExpired
    state "InvalidBackoff: fixed five minute delay" as InvalidBackoff

    [*] --> Pending: message and outbox commit
    Pending --> Leased: claim with SKIP LOCKED
    Leased --> Published: PUBLISH accepted then token fenced mark
    Leased --> RetryBackoff: publish error
    Leased --> Pending: cancel or expired lease release with zero delay
    Leased --> InvalidBackoff: local Hint v1 encode failure
    RetryBackoff --> Pending: jittered delay elapses
    InvalidBackoff --> Pending: five minutes elapse
    Leased --> LeaseExpired: crash or mark not committed before leased_until
    LeaseExpired --> Leased: another worker claims with a new token
    Published --> [*]

    note right of Leased
      A mark or release with a stale token affects zero rows and returns ErrLeaseLost.
      It never mutates a reclaimed or already published row.
    end note

    note left of Pending
      outbox_leased_state forces next_attempt_at to equal leased_until while a token is present.
      A published row has no eligibility time.
    end note
```

The two notes are the exam answers. The first says ownership is the token, not the clock. The second says the schema, not the worker, enforces the single eligibility clock.

### 10.3 Diagram 3 — crash after publish, lease expiry, and stale-token fencing

This is the shape of `test_crash_after_publish_before_mark_duplicate_event_id_and_lease_expiry` ([integration.py:2355-2430](../../tests/integration.py#L2355-L2430)), with the stale-token probes from the concurrency test ([integration.py:2470-2531](../../tests/integration.py#L2470-L2531)).

```mermaid
sequenceDiagram
    autonumber
    participant WA as Worker A
    participant DB as PostgreSQL 15.16
    participant R as Redis 8.6.1
    participant SUB as Subscriber
    participant WB as Worker B

    WA->>DB: BEGIN READ COMMITTED and claim one row with SKIP LOCKED
    DB-->>WA: event E, lease_token T1, leased_until t plus lease_duration, 2s in test and 15s default
    WA->>DB: COMMIT the claim
    Note over WA,DB: No row lock is held across Redis I/O
    WA->>R: PUBLISH channel with Hint v1 event_id E
    R-->>SUB: Hint v1 event_id E
    R-->>WA: integer subscriber count, zero is success
    WA->>DB: BEGIN and UPDATE published_at WHERE lease_token equals T1
    Note over WA,DB: Mark is blocked, then the test sends SIGKILL
    DB->>DB: Uncommitted mark rolls back, published_at stays null
    Note over DB: Lease T1 expires with next_attempt_at due
    WB->>DB: Claim the same row with a new lease_token T2
    DB-->>WB: event E, attempt_count 2
    WB->>R: PUBLISH the identical event_id E
    R-->>SUB: Duplicate Hint v1 event_id E
    WB->>DB: Mark with T2
    DB-->>WB: one row updated
    WA->>DB: Late mark with T1
    DB-->>WA: zero rows, ErrLeaseLost
```

The test kills A, so the last two lines are the stale-token SQL probe rather than a live retry by A. Both paths are the same fence: a token that is no longer current cannot mutate the row. The duplicate hint is not a bug; it is the visible cost of recovering from a crash without losing the event.

### 10.4 Diagram 4 — singleflight metrics under concurrent scrapes

This combines the normal coalescing path and the stalled-driver path ([worker_test.go:526-617](../../internal/outbox/worker_test.go#L526-L617), [worker.go:339-377](../../internal/outbox/worker.go#L339-L377)).

```mermaid
sequenceDiagram
    autonumber
    participant S1 as Scrape 1
    participant S2 as Scrape 2
    participant S3 as Scrape 3
    participant H as Metrics handler
    participant SF as Singleflight state
    participant DB as PostgreSQL

    S1->>H: GET /metrics
    H->>SF: lock and inspect inflight
    SF-->>H: no inflight read
    H->>DB: OutboxStats with StatsTimeout of 500ms
    S2->>H: GET /metrics
    H->>SF: join the existing read
    S3->>H: GET /metrics
    H->>SF: join the existing read
    Note over S1,DB: Each caller arms its own StatsTimeout plus 50ms timer after the unlock
    DB-->>SF: one MVCC snapshot or a timeout
    SF-->>H: clear inflight and close done
    H-->>S1: 200 with metrics
    H-->>S2: 200 with metrics
    H-->>S3: 200 with metrics
    Note over H,DB: If the driver ignores cancellation, each caller still gets 503 at its own timer
```

A disconnected first caller returns early but does not cancel the shared query, because the query uses a background context. That is what lets the remaining callers receive the same result instead of each starting a new database statement. The `50ms` margin is visible only in the failure path; in the success path it is unused.

## 11. Annotated code-reading tour

Read this section with the files open. Each stop names the exact range, the question the code answers, and the trap it closes.

### 11.1 Migration 004 and `migrate.go`: making state explicit

Start with the columns ([004:1-5](../../migrations/004_outbox_worker_lease.sql#L1-L5)). `attempt_count` is `NOT NULL DEFAULT 0` because every existing row has never been attempted. `next_attempt_at`, `leased_until`, and `lease_token` are nullable because an unpublished row may be waiting, leased, or parked, and a published row has none of them.

The backfill ([004:7-9](../../migrations/004_outbox_worker_lease.sql#L7-L9)) is one statement over unpublished rows. `LEAST(created_at, statement_timestamp())` makes the historical backlog eligible now, even if a clock skew produced a future `created_at`. The default is added only after the backfill ([004:11-12](../../migrations/004_outbox_worker_lease.sql#L11-L12)), so new inserts get `now()` without rewriting the historical decision.

Then read the six checks in order ([004:13-34](../../migrations/004_outbox_worker_lease.sql#L13-L34)). The first is an identifier firewall: the app grammar is the same one used by the channel and the ACL pattern, the event type is the only one the worker knows, and `seq > 0` matches the message sequence. The second rejects non-finite timestamps before they can poison ordering or age arithmetic. The third keeps the attempt count nonnegative. The fourth makes publication and eligibility mutually exclusive. The fifth pairs token and expiry. The sixth is the state machine: a leased row is unpublished, has been attempted, and has one clock.

The indexes ([004:36-46](../../migrations/004_outbox_worker_lease.sql#L36-L46)) are not generic "add an index on the foreign key" indexes. Each is partial on the exact predicate the worker uses. `outbox_unpublished_claim` includes the full `(app, next_attempt_at, created_at, id)` order, so the claim can use an index scan with a limit rather than sorting the backlog. `outbox_unpublished_age` avoids scanning published history for the oldest age. `outbox_active_leases` makes the active-lease gauge cheap.

`migrate.go` is the same machinery as Chapter 2, extended by one entry ([migrate.go:40-64](../../migrations/migrate.go#L40-L64)). The registry is ordered; `newMigration` hashes the exact SQL bytes ([migrate.go:66-78](../../migrations/migrate.go#L66-L78)); `Apply` uses one `READ COMMITTED` transaction, one advisory lock, and one commit ([migrate.go:87-176](../../migrations/migrate.go#L87-L176)). The checksum backfill for legacy rows is at [migrate.go:144-161](../../migrations/migrate.go#L144-L161). The compatibility gate is at [migrate.go:178-190](../../migrations/migrate.go#L178-L190).

The integration test creates a populated v3 database, runs the v4 `api` and `worker` and asserts both reject it with `unsupported_schema` and `migration_version = 3`, runs `migrate` twice, and checks the v4 columns, checks, and indexes ([integration.py:677-782](../../tests/integration.py#L677-L782), [integration.py:784-843](../../tests/integration.py#L784-L843)). The legacy row projection deliberately excludes the new columns, so the test can prove that the old data is unchanged while the new columns are backfilled ([integration.py:845-862](../../tests/integration.py#L845-L862)).

### 11.2 `internal/storage/outbox.go`: the database boundary

Read the sentinel errors first ([outbox.go:11-18](../../internal/storage/outbox.go#L11-L18)). `ErrNoOutboxEvent` is a normal empty-queue result, not an error to log as a failure. `ErrLeaseLost` is a normal fencing result, not a storage outage. `maxOutboxDelay = 24h` is the storage ceiling; the worker's defaults are much smaller, but the storage layer refuses an absurd delay even if a caller bypasses the worker config.

`ClaimOutboxEvent` ([outbox.go:38-82](../../internal/storage/outbox.go#L38-L82)) is the only place that mints a lease. The validation at [outbox.go:39-42](../../internal/storage/outbox.go#L39-L42) rejects a nil database, a malformed app, a non-positive duration, and a duration over 24 hours. The `BeginTx` at [outbox.go:43-47](../../internal/storage/outbox.go#L43-L47) is explicit `READ COMMITTED`, not the server default. The claim SQL is [outbox.go:49-64](../../internal/storage/outbox.go#L49-L64). The scan and error mapping are [outbox.go:66-77](../../internal/storage/outbox.go#L66-L77), and the commit is [outbox.go:78-81](../../internal/storage/outbox.go#L78-L81).

The `lease_expired` flag in the `RETURNING` list is not used to change the claim; it is a reporting fact. If the claimed row had a `leased_until`, its unified eligibility time was due, so this claim is recovering an expired lease. The worker increments `messaging_outbox_lease_recoveries_total` from that flag ([worker.go:189-192](../../internal/outbox/worker.go#L189-L192)).

`MarkOutboxPublished` and `ReleaseOutboxForRetry` ([outbox.go:84-104](../../internal/storage/outbox.go#L84-L104)) are deliberately tiny. The shared `updateOutboxLease` ([outbox.go:106-130](../../internal/storage/outbox.go#L106-L130)) is where the validation, explicit transaction, `RowsAffected`, `ErrLeaseLost`, and commit live. The comment at [outbox.go:110-111](../../internal/storage/outbox.go#L110-L111) is the delayed-commit argument in one sentence.

`OutboxStats` ([outbox.go:132-152](../../internal/storage/outbox.go#L132-L152)) is one statement, not three round trips. The first subquery counts the backlog, the second computes the oldest age with a floor at zero, and the third counts active leases with `leased_until > statement_timestamp()`. The Go clamp at [outbox.go:148-150](../../internal/storage/outbox.go#L148-L150) is a second defence for a future-dated row. A single statement gives the three gauges one snapshot; they cannot disagree because a claim committed between them.

### 11.3 `internal/broker/hint.go` and `redis.go`: the narrow wire

`hint.go` is short enough to read in one sitting. The constants define the schema version, the only event type, the timestamp layout, and the channel prefix/separator ([hint.go:12-18](../../internal/broker/hint.go#L12-L18)). The app-name regex is intentionally the same grammar used by the migration and the ACL pattern ([hint.go:20-24](../../internal/broker/hint.go#L20-L24)). The `Hint` struct is the seven-field contract ([hint.go:26-34](../../internal/broker/hint.go#L26-L34)). `Channel` ([hint.go:36-41](../../internal/broker/hint.go#L36-L41)) validates before concatenating. `EncodeHint` ([hint.go:43-57](../../internal/broker/hint.go#L43-L57)) rejects a zero time and a year outside `0000..9999`, lowercases the UUIDs, formats UTC microseconds, and marshals the struct. The field order in the JSON is the struct order; the test asserts the field set, not the order.

`redis.go` is the only file in the package with network code. The `Publisher` interface ([redis.go:21-25](../../internal/broker/redis.go#L21-L25)) keeps the worker testable with a fake. The error sentinels ([redis.go:27-34](../../internal/broker/redis.go#L27-L34)) are the vocabulary the worker logs. `ErrorCategory` ([redis.go:36-65](../../internal/broker/redis.go#L36-L65)) maps an error to a low-cardinality string; it checks context cancellation before network errors and classifies `ErrAuth` and `ErrPermission` (mapped from `NOAUTH`, `WRONGPASS`, and `NOPERM` in `readReply` at [redis.go:283-291](../../internal/broker/redis.go#L283-L291)) as well as stale sockets.

`ParseRedisURL` and `normalized` ([redis.go:78-133](../../internal/broker/redis.go#L78-L133)) are the security boundary for configuration. A password is mandatory; a database other than 0 is rejected; a query or fragment is rejected; an IPv6 literal must be bracketed; CR, LF, and NUL in a credential are rejected. `NewRedisClient` ([redis.go:148-170](../../internal/broker/redis.go#L148-L170)) clones the TLS config, enforces TLS 1.2, and derives the server name.

The pool ([redis.go:180-242](../../internal/broker/redis.go#L180-L242)) reuses idle sockets but ages them out. `command` ([redis.go:253-265](../../internal/broker/redis.go#L253-L265)) writes only binary-safe bulk strings. `readReply` ([redis.go:267-315](../../internal/broker/redis.go#L267-L315)) is the parser that must not trust the server: line length, CRLF, bulk length, bulk CRLF, and integer syntax are all checked. `staleSocket` ([redis.go:317-322](../../internal/broker/redis.go#L317-L322)) defines the one retryable class. `sanitized` ([redis.go:324-338](../../internal/broker/redis.go#L324-L338)) maps errors to safe sentinels. `exchange` ([redis.go:340-374](../../internal/broker/redis.go#L340-L374)) owns the deadline and authentication. `execute` ([redis.go:376-404](../../internal/broker/redis.go#L376-L404)) is the retry loop with the duplicate-hint comment. `Publish` and `Ping` ([redis.go:406-419](../../internal/broker/redis.go#L406-L419)) are the only public operations.

The test suite for this package is the best evidence for the parser and pool claims: nine tests cover Hint validation, URL/TLS/auth categories, reply bounds, discard-on-error, the single stale-socket retry, interrupted reads, and concurrent TLS. The evidence summary lists them at [F2.1.md:26](../engineering/evidence/F2.1.md#L26).

### 11.4 `internal/outbox/worker.go`: the run loop and its budgets

Start with `Config` and `DefaultConfig` ([worker.go:45-67](../../internal/outbox/worker.go#L45-L67)). The defaults are the numbers a reader should memorize:

| Setting | Default | Bound |
| --- | --- | --- |
| `lease_duration` | `15s` | `500ms..5m`, storage ceiling `24h` |
| `claim_timeout` | `2s` | `100ms..30s` |
| `publish_timeout` | `2s` | `100ms..30s`, strictly less than the lease |
| `mark_timeout` | `2s` | `100ms..30s` |
| `poll_interval` | `250ms` | `10ms..30s` |
| `retry_base` | `500ms` | `50ms..1m` |
| `retry_max` | `30s` | `50ms..10m`, storage ceiling `24h` |
| `broker_cooldown_base` | `250ms` | `10ms..10s` |
| `broker_cooldown_max` | `2s` | `10ms..30s` |
| `drain_timeout` | `8s` | `1s..60s`, at least publish plus mark |
| `stats_timeout` | `500ms` | `50ms..5s` |

`Validate` ([worker.go:69-104](../../internal/outbox/worker.go#L69-L104)) enforces every bound and the cross-field rules: publish strictly shorter than lease, retry base not above max, cooldown base not above max, and drain at least publish plus mark. Startup rejects an invalid configuration; it does not silently correct it.

`Run` ([worker.go:168-206](../../internal/outbox/worker.go#L168-L206)) is a single-threaded claim loop. It records `claimStart` before the database call, uses `ClaimTimeout`, breaks on context cancellation, ignores `ErrNoEvent` as an empty queue, counts other claim errors, and sleeps `PollInterval` when there is no work. A successful claim increments `claims`; an expired lease increments `lease_recoveries`. The dispatch outcome controls the worker cooldown: a failed publish grows it, an accepted publish resets it.

`dispatch` ([worker.go:216-257](../../internal/outbox/worker.go#L216-L257)) is the per-event state machine:

1. Create an `opCtx` from `context.WithoutCancel(parent)` with `DrainTimeout`, so a shutdown does not abort in-flight work immediately ([worker.go:216-220](../../internal/outbox/worker.go#L216-L220)).
2. If the parent is already cancelled, release with zero delay and return skipped ([worker.go:221-224](../../internal/outbox/worker.go#L221-L224)).
3. Encode the hint; on a local failure, count it and release with `5m` ([worker.go:225-231](../../internal/outbox/worker.go#L225-L231)).
4. Compute the remaining lease and refuse to publish if it is gone ([worker.go:232-236](../../internal/outbox/worker.go#L232-L236)).
5. Cap the publish budget to `min(publish_timeout, remaining)`, increment `w.publishAttempts`, and publish ([worker.go:237-250](../../internal/outbox/worker.go#L237-L250)).
6. On success, count the publish success (`w.publishSuccess`), increment the zero-subscriber counter if `subs == 0`, and call `mark` ([worker.go:251-256](../../internal/outbox/worker.go#L251-L256)).
7. On failure, count the error, log a category, release with `RetryDelay(attempt_count)`, and return failed ([worker.go:245-249](../../internal/outbox/worker.go#L245-L249)).

`release` ([worker.go:259-274](../../internal/outbox/worker.go#L259-L274)) wraps the release in `MarkTimeout` and distinguishes success, `ErrLeaseLost`, and a storage failure. `retriesScheduled` increments only when the delay is positive; a zero-delay cancellation release is not a retry. `mark` ([worker.go:294-318](../../internal/outbox/worker.go#L294-L318)) is the three-attempt loop described above. `storageFailure` ([worker.go:324-331](../../internal/outbox/worker.go#L324-L331)) turns a SQLSTATE into a `sqlstate_XXXXX` category and logs only the operation, outcome, and category.

`stats` ([worker.go:341-377](../../internal/outbox/worker.go#L341-L377)) is the singleflight implementation. The `statsRead` struct ([worker.go:333-337](../../internal/outbox/worker.go#L333-L337)) is the shared result. The goroutine uses `context.Background()` with `StatsTimeout`; the callers wait on `ctx.Done`, `timer.C`, or `call.done`. The timer is created after `statsMu.Unlock` at [worker.go:363-367](../../internal/outbox/worker.go#L363-L367). The comment at [worker.go:364-366](../../internal/outbox/worker.go#L364-L366) explains the 50 ms margin.

`Handler` ([worker.go:385-410](../../internal/outbox/worker.go#L385-L410)) is the operational surface: `healthz`, `readyz`, `metrics`, all `no-store`. `writeMetrics` ([worker.go:412-434](../../internal/outbox/worker.go#L412-L434)) is the full list of 17 label-free families. The metrics test asserts all 17 names and the `no-store` header ([integration.py:2266-2274](../../tests/integration.py#L2266-L2274)).

The unit test file is the compact proof of the loop: config validation, clamped jitter, lease recovery, mark retry cases, cooldown, release failure privacy, claim failure, skip/release, cancellation with a claim in hand, drain while publishing, HTTP metrics, concurrent metrics, stats timeout, hung driver, and the publish budget cap ([worker_test.go:82-645](../../internal/outbox/worker_test.go#L82-L645)).

### 11.5 `cmd/messaging/main.go`, `compose.yaml`, and `scripts/prepare.sh`

`main.go` has two configurations, not one. The pool defaults are chosen before `sql.Open` ([main.go:353-370](../../cmd/messaging/main.go#L353-L370)); the worker gets `4/2`, the API gets `16/4`. `parsePoolConfigWithDefaults` validates every override and clamps the default idle count to the open count ([main.go:78-119](../../cmd/messaging/main.go#L78-L119)). The worker parser ([main.go:121-173](../../cmd/messaging/main.go#L121-L173)) reads `LISTEN_ADDR`, `REDIS_URL`, `APP_ID`, and the eleven outbox duration overrides, then calls `Validate`. The API parser loads the issuer and public keys ([main.go:398-401](../../cmd/messaging/main.go#L398-L401)).

`runWorker` ([main.go:267-346](../../cmd/messaging/main.go#L267-L346)) is the lifecycle:

- parse the worker config;
- check schema compatibility with a 10-second startup context;
- construct the Redis client (no dial yet);
- construct the worker with `storage.Store{DB: db}` and a readiness closure that re-checks compatibility;
- build an `http.Server` with explicit header, read, write, idle, and header-size bounds ([main.go:293-301](../../cmd/messaging/main.go#L293-L301));
- listen before starting the goroutines, so a bind failure is a startup error;
- run the worker and the server concurrently;
- on `ctx.Done`, cancel the worker first, wait `DrainTimeout + 1s`, shut down HTTP with a 2-second bound, and return a categorized error if the drain times out ([main.go:315-331](../../cmd/messaging/main.go#L315-L331));
- if the server fails first, cancel the worker and wait for the same drain ([main.go:332-345](../../cmd/messaging/main.go#L332-L345)).

`waitWorker` ([main.go:256-265](../../cmd/messaging/main.go#L256-L265)) is the bounded wait; its test covers completion before the limit and a timeout ([main_test.go:733-751](../../cmd/messaging/main_test.go#L733-L751)).

`compose.yaml` is the lab contract. The shared engine anchor sets `read_only`, drops all capabilities, and sets `no-new-privileges` ([compose.yaml:1-10](../../compose.yaml#L1-L10)). The database URL has `sslmode=disable&connect_timeout=5` because this is a loopback lab, not a production TLS claim ([compose.yaml:11-12](../../compose.yaml#L11-L12)). Redis is the hardened service described above ([compose.yaml:28-57](../../compose.yaml#L28-L57)). The API publishes only `127.0.0.1:${MESSAGING_PORT:-18094}:8090` ([compose.yaml:74-75](../../compose.yaml#L74-L75)). The worker publishes only `127.0.0.1:${MESSAGING_WORKER_PORT:-18095}:8091` and declares the 12-second stop grace ([compose.yaml:79-89](../../compose.yaml#L79-L89)).

`prepare.sh` is the secret and build path ([prepare.sh:1-32](../../scripts/prepare.sh#L1-L32)): `umask 077`, four independent secrets, mode `600`, a backfill for existing environments, and a static `CGO_ENABLED=0` Linux binary. The passwords are generated, not committed, and the development environment file is explicitly mode-checked by the verification evidence ([F2.1.md:9](../engineering/evidence/F2.1.md#L9)).

### 11.6 `tests/integration.py`: how the F2.1 claims are falsified

The suite is not a happy-path suite. For F2.1, read the harness first:

- `OUTBOX_METRICS` is the exact 17-name list ([integration.py:75-85](../../tests/integration.py#L75-L85)).
- `disposable_worker` starts a worker container against a scratch database, a chosen app, a chosen Redis URL, and environment overrides, waits for `/readyz` or `/healthz`, and removes the container in `finally` ([integration.py:216-244](../../tests/integration.py#L216-L244)).
- `redis_subscriber` starts `redis-cli --user testsub` inside the Redis container, reads the subscribe acknowledgements, and yields a `next_hint` function that parses the three-frame Pub/Sub message and keeps the raw payload ([integration.py:246-311](../../tests/integration.py#L246-L311)).
- `redis_cli` runs a command inside the Redis container with optional `REDISCLI_AUTH` and user ([integration.py:331-342](../../tests/integration.py#L331-L342)).
- `outbox_row` projects the seven facts the tests care about: id, published, published_at, attempts, leased, has_leased_until, has_next_attempt ([integration.py:948-961](../../tests/integration.py#L948-L961)).
- `write_gate` installs a `BEFORE` trigger that takes the advisory gate, and `advisory_gate` holds the matching transaction lock ([integration.py:1055-1074](../../tests/integration.py#L1055-L1074), [integration.py:1026-1029](../../tests/integration.py#L1026-L1029)).
- `blocked_outbox_backend` finds exactly one backend whose query is an `UPDATE outbox` and whose blocker is the gate PID ([integration.py:2209-2218](../../tests/integration.py#L2209-L2218)).

Then read the seven F2.1 tests in order of the guarantees they establish:

1. **Hint shape, zero subscribers, metrics, privacy** ([integration.py:2220-2284](../../tests/integration.py#L2220-L2284)). A zero-subscriber publish marks the row with `attempt_count = 1`; a live subscriber receives the exact seven-field payload; `/healthz`, `/readyz`, and `/metrics` return `200` with `no-store`; all 17 metric families are present; and neither `/metrics` nor the worker logs contain the app, room, event ID, body, client key, or passwords.
2. **Broker outage and recovery** ([integration.py:2286-2353](../../tests/integration.py#L2286-L2353)). Redis is stopped; the API stays `200` on `/readyz`, accepts a send, replays it, and serves history; a cold worker starts with `healthz = 200` and `readyz = 503`; the running worker is unready and reports backlog, age, publish errors, and scheduled retries; after Redis restarts, both recover, the row is marked, `attempt_count >= 2`, and the backlog and age return to zero.
3. **Crash after publish before mark** ([integration.py:2355-2430](../../tests/integration.py#L2355-L2430)). The advisory-lock trigger traps the mark, `SIGKILL` kills the worker, the claim survives, no row lock remains, the lease expires, a replacement republishes the identical `event_id`, marks with `attempt_count = 2`, increments lease recoveries, and history still has one message.
4. **Two-worker exclusivity and token fencing** ([integration.py:2432-2593](../../tests/integration.py#L2432-L2593)). A simulated active lease is visible in metrics; a replacement token isolates token-only fencing; stale-token mark and release both affect zero rows; the replacement worker reclaims after expiry; 20 events across two rooms produce 20 distinct event IDs, sequences `1..10` per room, and a total of 20 publications.
5. **ACL isolation, auth-failure log hygiene, tenant isolation, graceful shutdown** ([integration.py:2595-2679](../../tests/integration.py#L2595-L2679)). Unauthenticated `PING` and `PUBLISH` are `NOAUTH`; a bad password is `WRONGPASS`; `worker` succeeds on `PING` and the demo channel but gets `NOPERM` on another app and on `SUBSCRIBE`; an invalid-credential worker logs `redis_auth_error` with no secret leakage; an `app_a` worker leaves `app_b` untouched; `docker stop -t 12` exits `0`.
6. **Check constraints and future timestamps** ([integration.py:2681-2801](../../tests/integration.py#L2681-L2801)). All six checks raise `23514` with their exact names; a future-dated row reports backlog `1` and age `0` and is not claimed.
7. **v3 to v4 upgrade** ([integration.py:677-782](../../tests/integration.py#L677-L782)). Both binaries reject v3; two migrations are idempotent; the legacy rows are unchanged; unpublished rows become immediately eligible; published rows keep `next_attempt_at IS NULL`; the v4 schema is exact.

The test file is long because the negative cases are the product. A chapter that only quoted the happy path would miss the reason the code is shaped this way.

## 12. Hands-on local fault drills

These drills run against the disposable local Compose stack. The development volume is branch-scoped, the destructive SQL probes are wrapped in transactions that roll back, and the Redis ACL checks use the lab's generated credentials. Do **not** run `tests/integration.py` against a shared or production database; it is written for the sentinel-guarded disposable verifier. Do not paste real tokens, room IDs, or passwords into shared logs.

### 12.0 Common setup

From the repository root:

```bash
make up
export PROJECT="$(make -s project)"
export COMPOSE_PROJECT_NAME="$PROJECT"
export APORT="$(docker compose --env-file .local/dev.env -p "$PROJECT" port api 8090 | awk -F: '{print $NF}')"
export WPORT="$(docker compose --env-file .local/dev.env -p "$PROJECT" port worker 8091 | awk -F: '{print $NF}')"
export MESSAGING_PORT="$APORT"
export MESSAGING_WORKER_PORT="$WPORT"
export BASE="http://127.0.0.1:$APORT"
export WORKER="http://127.0.0.1:$WPORT"
curl -fsS "$BASE/readyz" && echo
curl -fsS "$WORKER/readyz" && echo
```

`make up` builds the image, starts PostgreSQL, runs `migrate`, then starts the API and worker. `make smoke` is an optional end-to-end check: it sends a message through the API and waits for the worker's `messaging_outbox_published_total` to reach at least one with a zero backlog ([smoke.py:88-102](../../scripts/smoke.py#L88-L102)). The Compose port and environment definitions are at [compose.yaml:64-94](../../compose.yaml#L64-L94); the Make targets are at [Makefile:12-27](../../Makefile#L12-L27).

The Python helpers mint synthetic tokens with `.local/devissuer` and derive their module-level `BASE` from `MESSAGING_PORT` and `COMPOSE_PROJECT_NAME` ([smoke.py:19-61](../../scripts/smoke.py#L19-L61)). A quick sanity check:

```bash
.local/devissuer token .local/issuer human drill-human "send history"
```

### 12.1 Drill 1 — watch a live Hint v1 and verify the worker ACL

This drill creates a private group, subscribes with the drill subscriber, sends a message, and prints the raw hint. It then proves the worker identity is narrower than the subscriber identity.

Create a room and capture its ID:

```bash
ROOM=$(python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
provisioner = client("service", "drill-hint", "provision")
print(provisioner.provision("group", [
    {"kind": "human", "sub": "drill-hint-a"},
], visibility="private", admission="managed"))
PY
)
echo "ROOM=$ROOM"
CHANNEL="messaging:v1:app:demo:conv:$(printf '%s' "$ROOM" | tr 'A-Z' 'a-z')"
```

Start the subscriber in the background. It uses the lab's `testsub` user, which is the verifier/drill identity, not the worker identity. The `timeout` closes the subscriber after 20 seconds:

```bash
timeout 20 docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  sh -c 'REDISCLI_AUTH="$REDIS_TEST_PASSWORD" exec redis-cli --user testsub --raw SUBSCRIBE "$1"' \
  _ "$CHANNEL" > /tmp/f21-hint.txt &
for _ in $(seq 1 50); do grep -q '^subscribe$' /tmp/f21-hint.txt && break; sleep .1; done
```

Send a message from the human member:

```bash
python3 - "$ROOM" <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
room = sys.argv[1]
sender = client("human", "drill-hint-a", "send")
print(sender.send(room, "drill-hint-key-1", "this body must never appear in the hint"))
PY
sleep 1
cat /tmp/f21-hint.txt
```

Expected frames include:

```text
subscribe
messaging:v1:app:demo:conv:<room>
1
message
messaging:v1:app:demo:conv:<room>
{"schema_version":1,"event_id":"<outbox-uuid>","event_type":"message.created.v1","app":"demo","conversation_id":"<room>","seq":1,"created_at":"..."}
```

The payload has seven fields and no body text. If you search the raw file for the text `this body must never appear`, it must not be found. The `event_id` is the outbox row's ID, not the message ID; `(conversation_id, seq)` identifies the canonical message.

Now verify the ACLs. The unauthenticated commands must fail with `NOAUTH`; the worker must succeed on `PING` and the demo channel, fail on another app, and fail on `SUBSCRIBE`; a wrong password must fail with `WRONGPASS`:

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  redis-cli -h 127.0.0.1 PING
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  redis-cli -h 127.0.0.1 PUBLISH "messaging:v1:app:demo:conv:$ROOM" "{}"

docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" exec redis-cli --user worker PING'
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" exec redis-cli --user worker PUBLISH "$1" "{}"' \
  _ "messaging:v1:app:demo:conv:$ROOM"
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" exec redis-cli --user worker PUBLISH "$1" "{}"' \
  _ "messaging:v1:app:other:conv:$ROOM"
timeout 5 docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" exec redis-cli --user worker SUBSCRIBE "$1"' \
  _ "messaging:v1:app:demo:conv:$ROOM"
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T redis \
  sh -c 'REDISCLI_AUTH=definitely-not-the-password exec redis-cli --user worker PING'
```

Expected results: `NOAUTH`, `NOAUTH`, `PONG`, an integer subscriber count, `NOPERM`, `NOPERM`, and `WRONGPASS`. The worker's `PUBLISH` to the demo channel returns `0` if your subscriber has already disconnected; zero is success, as the next drill explains. The integration test asserts the same ACL matrix at [integration.py:2595-2617](../../tests/integration.py#L2595-L2617).

### 12.2 Drill 2 — stop Redis, keep writing, watch the backlog drain

This is the central F2.1 boundary. Stop Redis, send through the API, observe the API and worker readiness split, inspect the metrics, then restart Redis and watch recovery.

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" stop redis

curl -s -o /dev/null -w 'api readyz: %{http_code}\n' "$BASE/readyz"
python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
provisioner = client("service", "drill-outage", "provision")
room = provisioner.provision("group", [
    {"kind": "human", "sub": "drill-outage-a"},
], visibility="private", admission="managed")
sender = client("human", "drill-outage-a", "send history")
sent = sender.send(room, "drill-outage-key", "committed while Redis is down")
print("sent seq", sent["seq"], "id", sent["id"])
print("history", sender.history(room))
print("ROOM", room)
PY
```

The send and the history read must succeed. The API's `/readyz` must stay `200`, because its readiness check is schema compatibility, not Redis ([main.go:410-415](../../cmd/messaging/main.go#L410-L415)). Now inspect the worker:

```bash
curl -s -o /dev/null -w 'worker readyz: %{http_code}\n' "$WORKER/readyz"
curl -s "$WORKER/readyz"; echo
curl -s "$WORKER/metrics" | grep -E '^messaging_outbox_(backlog|oldest_unpublished_age_seconds|publish_errors_total|retries_scheduled_total) '
```

Expected: worker `readyz: 503`, body `{"error":"unready"}`, and a backlog of at least `1` with a positive oldest age, at least one publish error, and at least one scheduled retry. The worker is alive (`/healthz` should be `200`) but unready, which is exactly the distinction between liveness and readiness.

Restart Redis and wait for recovery:

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" start redis
for _ in $(seq 1 60); do
  backlog=$(curl -s "$WORKER/metrics" | awk '/^messaging_outbox_backlog /{print $2}')
  ready=$(curl -s -o /dev/null -w '%{http_code}' "$WORKER/readyz")
  echo "readyz=$ready backlog=$backlog"
  [ "$backlog" = "0" ] && [ "$ready" = "200" ] && break
  sleep 1
done
```

The default retry cap is `30s`, so recovery can take up to roughly half a minute; the loop allows a minute. The integration test uses shorter overrides for speed, but the production defaults are what the loop exercises ([integration.py:2286-2353](../../tests/integration.py#L2286-L2353)). The row's `attempt_count` will normally be at least `2` once the outage produced a failed attempt, and the lease fields should be clear once it is published.

### 12.3 Drill 3 — simulate a lease, fence a stale token, and trip a check

This drill stops the worker so the row cannot be claimed, sends a message, simulates a lease in SQL, proves a stale token updates zero rows, and proves the `outbox_leased_state` check rejects two disagreeing clocks. All SQL is inside a transaction that ends in `ROLLBACK`.

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" stop worker

ROOM2=$(python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
provisioner = client("service", "drill-lease", "provision")
room = provisioner.provision("group", [
    {"kind": "human", "sub": "drill-lease-a"},
], visibility="private", admission="managed")
sender = client("human", "drill-lease-a", "send")
sender.send(room, "drill-lease-key", "pending for the lease probe")
print(room)
PY
)
echo "ROOM2=$ROOM2"

docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -v ON_ERROR_STOP=1 -U postgres -d messaging <<SQL
BEGIN;

-- Simulate an active lease. The unified clock is mandatory.
UPDATE outbox
SET lease_token = gen_random_uuid(),
    leased_until = statement_timestamp() + interval '10 seconds',
    next_attempt_at = statement_timestamp() + interval '10 seconds',
    attempt_count = attempt_count + 1
WHERE app = 'demo' AND conversation = '$ROOM2' AND published_at IS NULL;

SELECT id, attempt_count, lease_token IS NOT NULL AS leased,
       leased_until = next_attempt_at AS one_clock
FROM outbox WHERE app = 'demo' AND conversation = '$ROOM2';

-- A stale token cannot mark the row.
WITH updated AS (
    UPDATE outbox
    SET published_at = statement_timestamp(), leased_until = NULL,
        lease_token = NULL, next_attempt_at = NULL
    WHERE app = 'demo' AND conversation = '$ROOM2' AND published_at IS NULL
      AND lease_token = '00000000-0000-0000-0000-000000000000'
    RETURNING 1
) SELECT count(*) AS stale_token_marks FROM updated;

-- The check rejects a second, disagreeing clock.
DO \$\$
DECLARE outcome text;
BEGIN
    BEGIN
        UPDATE outbox
        SET leased_until = leased_until + interval '1 second'
        WHERE app = 'demo' AND conversation = '$ROOM2' AND lease_token IS NOT NULL;
        outcome := 'accepted';
    EXCEPTION WHEN check_violation THEN
        outcome := 'rejected_23514';
    END;
    RAISE NOTICE 'leased-state probe: %', outcome;
END \$\$;

SELECT attempt_count, published_at IS NULL AS still_pending,
       lease_token IS NOT NULL AS still_leased
FROM outbox WHERE app = 'demo' AND conversation = '$ROOM2';

ROLLBACK;
SQL
```

Expected: `one_clock = t`, `stale_token_marks = 0`, a notice `leased-state probe: rejected_23514`, and the row still pending and leased before the rollback. The rollback removes the simulated lease. Start the worker again and watch it claim and publish the row normally:

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" start worker
for _ in $(seq 1 40); do
  state=$(docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
    psql -XqAt -U postgres -d messaging -c \
    "SELECT published_at IS NOT NULL, attempt_count FROM outbox WHERE app='demo' AND conversation='$ROOM2';")
  echo "$state"
  case "$state" in t\|*) break;; esac
  sleep 1
done
```

The published row should show `t|1` because the rolled-back SQL lease was never committed and never visible to the worker (a count above `1` would mean a real broker retry occurred). The constraint probe mirrors the integration test at [integration.py:2681-2778](../../tests/integration.py#L2681-L2778); the stale-token probe mirrors [integration.py:2470-2485](../../tests/integration.py#L2470-L2485).

### 12.4 Drill 4 — audit metrics and logs for content and secrets

The final drill checks the observation boundary. The worker's metrics are label-free, and its logs must not contain message content, client keys, room or event IDs, channels, or credentials.

```bash
curl -s "$WORKER/metrics" > /tmp/f21-metrics.txt
printf 'metric families: '
grep -c '^messaging_outbox_' /tmp/f21-metrics.txt
printf 'labelled metrics: '
grep -cE '^messaging_outbox_[a-z_]+\{' /tmp/f21-metrics.txt || true

WORKER_CONTAINER=$(docker compose --env-file .local/dev.env -p "$PROJECT" ps -q worker)
docker logs "$WORKER_CONTAINER" > /tmp/f21-worker.log 2>&1
REDIS_PW=$(awk -F= '$1=="REDIS_PASSWORD"{print $2}' .local/dev.env)
for label_value in "room:$ROOM2" "app:demo" "redis-password:$REDIS_PW"; do
  label=${label_value%%:*}
  value=${label_value#*:}
  printf '%s matches: ' "$label"
  grep -F -c "$value" /tmp/f21-worker.log || true
done
```

Expected: `metric families: 17`, `labelled metrics: 0`, and `0` matches for the room, app, and Redis password in the worker log. The API log is not part of this audit; the worker log is the one that could see event metadata. The integration test checks the raw hint, `/metrics`, and `docker logs` for the app, room, event ID, body, client key, and all three passwords ([integration.py:2275-2284](../../tests/integration.py#L2275-L2284)). If a match is non-zero, stop and find out which field leaked; do not paste the matching line into a shared report.

Clean up:

```bash
make down
# make reset
```

`make down` stops the stack and keeps the branch-scoped volume. `make reset` also removes the volume, which is the right choice after a destructive experiment. Do not run `make reset` if you need the local history for a later drill.

## 13. Supervisor walkthrough Q&A

These are the questions a careful reviewer is most likely to ask during the F2.1 walkthrough. Answer in the order: invariant, mechanism, evidence, disproof.

### Q1. Why not publish to Redis inside the HTTP handler? It would remove the worker and the outbox.

**Model answer.** Because the handler would have to choose between three bad outcomes. If it publishes before commit, a rollback leaves a hint for a message that does not exist. If it publishes after commit, a crash or broker outage loses the hint with no durable record that it is owed. If it publishes inside the transaction, the conversation row lock is held across a Redis dial, `AUTH`, and reply wait, so a broker stall becomes a message-write stall and every sender in that room queues behind it. The outbox row is already committed with the message ([messages.go:65-75](../../internal/storage/messages.go#L65-L75)); the worker simply consumes it. The API has no Redis client and the broker outage test proves the API still commits and serves history ([integration.py:2298-2302](../../tests/integration.py#L2298-L2302)).

**Disproof.** Make the API's send path depend on a Redis client and stop Redis; a send or a `/readyz` should fail. It does not. Hold a conversation lock and try to publish inside it; another sender to the same room should block for the broker timeout, which is exactly the coupling F2.1 removes.

### Q2. Why one eligibility timestamp instead of separate `next_attempt_at` and `leased_until` clocks?

**Model answer.** Two clocks can disagree, and every disagreement hides a policy. If `next_attempt_at` is in the past and `leased_until` is in the future, is the row claimable? A yes lets a second worker claim a row whose first owner may still be publishing; a no makes the row invisible until the lease expires even though the retry clock says it is due. The schema chooses one answer: while a token exists, `next_attempt_at` **equals** `leased_until`, enforced by `outbox_leased_state` ([004:31-34](../../migrations/004_outbox_worker_lease.sql#L31-L34)). An expired lease is just a due row. The claim, the retry release, and the stats query all use the same column, so there is no second policy to keep in sync.

**Disproof.** Try to store a row with a token and `next_attempt_at <> leased_until`; the database must reject it with `23514` and the constraint name. The integration probe exercises the same constraint and asserts its exact name ([integration.py:2757-2769](../../tests/integration.py#L2757-L2769)).

### Q3. Why token-only fencing instead of `leased_until > statement_timestamp()`?

**Model answer.** A publish can start inside the lease and finish just after it. If no other worker has reclaimed the row, the hint was accepted and the mark should be recorded. A strict clock predicate would reject that mark, leave the row unpublished, and force a duplicate publish when the lease expires. The token predicate accepts the mark because the owner still holds the current token. If another worker has reclaimed the row, the reclaim minted a new token, so the late owner's update matches zero rows and returns `ErrLeaseLost`. The token is the ownership fact; the clock is a scheduling hint. The worker still caps the publish budget to the remaining lease, so the network operation cannot start outside the window ([worker.go:232-241](../../internal/outbox/worker.go#L232-L241)).

**Disproof.** Simulate a lease with token T1, replace it with T2 while the row is still unpublished, and run the mark or release predicate with T1. Both must affect zero rows and preserve `published_at IS NULL` (the test does this at [integration.py:2461-2485](../../tests/integration.py#L2461-L2485)). If either updates the row, fencing is broken.

### Q4. Why is `PUBLISH` returning `0` a success? Aren't we dropping the notification?

**Model answer.** Zero means the broker accepted the command and no client was subscribed at that instant. The hint is a transient wake-up signal, not the message and not a durable delivery. Retrying until someone subscribes would pin the row forever in a quiet room; the backlog would grow without bound and the oldest-age gauge would become meaningless. A subscriber that was absent recovers through history. The worker increments `messaging_outbox_zero_subscriber_publishes_total` and marks the row ([worker.go:251-256](../../internal/outbox/worker.go#L251-L256)). The test publishes with zero subscribers and observes a published row with `attempt_count = 1` and clear lease fields ([integration.py:2225-2237](../../tests/integration.py#L2225-L2237)).

**Disproof.** Make zero a failure and leave the row unpublished; a quiet room with no subscriber will never drain. The backlog gauge will stay above zero forever, which is exactly the wrong operational signal.

### Q5. A worker crashes after `PUBLISH` but before the mark. What does the system promise?

**Model answer.** At-least-once delivery of the **hint**, not exactly-once. The row stays unpublished; after `leased_until` another worker reclaims it and republishes the identical `event_id` (the outbox row's UUID). The canonical message is still one row in `messages`. Consumers must deduplicate by `event_id` and fetch history rather than treating the hint as the body ([outbox-delivery.md:21](../decisions/outbox-delivery.md#L21)). The crash test proves the claim survives, the mark does not, no row lock remains, the replacement republishes the same `event_id`, and history has exactly one message ([integration.py:2395-2430](../../tests/integration.py#L2395-L2430)).

**Disproof.** Kill a worker after the subscriber receives the hint but before the mark commits; if the row becomes published or no duplicate hint arrives after lease expiry, the recovery path is wrong. If history gains a second message, the outbox duplicate has corrupted the canonical log, which would be a much worse bug.

### Q6. Why three mark attempts but only one publish? Why not republish when the mark fails?

**Model answer.** The publish already succeeded; the only uncertain operation is the database mark. Republishing would turn every transient database blip into a guaranteed duplicate hint for subscribers. The worker therefore retries only the mark, at most three total attempts, with jittered 50 ms and 150 ms limits and only for transient errors ([worker.go:294-318](../../internal/outbox/worker.go#L294-L318)). If all three fail, it leaves the lease to expire; another worker will republish after the lease, which is the at-least-once fallback. `ErrLeaseLost` is terminal immediately because another owner has taken the row. The unit test covers lost, retried, persistent, permanent, and unknown errors and asserts the publish count is exactly one in every case ([worker_test.go:204-236](../../internal/outbox/worker_test.go#L204-L236)).

**Disproof.** Make the mark fail transiently and count `PUBLISH` calls; if the count is greater than one inside the mark window, the worker is republishing unnecessarily. Make the mark fail permanently and check that the row remains unpublished with a lease; another worker must recover it.

### Q7. Why singleflight `/metrics`, and why the extra 50 ms?

**Model answer.** A scrape is cheap to start and easy to storm. Without coalescing, every scrape runs its own three-subquery statistics statement, which multiplies database load during an incident. The worker keeps one in-flight read; overlapping scrapes join it, and the shared query uses a background context with `StatsTimeout`, so a disconnected first caller does not cancel work for the others ([worker.go:341-377](../../internal/outbox/worker.go#L341-L377)). Each caller waits on its own context, the shared result, or a timer of `StatsTimeout + 50ms`. The margin lets a normal query timeout finish recording the storage failure before the caller returns; if the driver ignores cancellation, the caller still gets a bounded `503` rather than hanging. The timer starts after the singleflight lock is released, so lock contention cannot consume the caller's budget. The test runs nine concurrent scrapes with one query and a cancelled first caller, and a separate test makes the driver hang ([worker_test.go:526-617](../../internal/outbox/worker_test.go#L526-L617)).

**Disproof.** Remove the coalescing and count queries under concurrent scrapes; the count should rise with the number of scrapes. Remove the caller timer and make the driver hang; the handler should hang. Remove the 50 ms margin and a normal stats timeout may return before the storage failure is counted, making the 503 cause ambiguous.

### Q8. What exactly is verified, and what is still a proposal?

**Model answer.** F2.1 is verified locally at `3658167`: schema v4 and migration 004, leased claiming, token-fenced publication and retry release, Hint v1 framing, zero-subscriber handling, Redis ACL hardening and tenant isolation, API independence from Redis, singleflight metrics, and graceful drain. The evidence is [F2.1.md:1-31](../engineering/evidence/F2.1.md#L1-L31). The verified environment is one PostgreSQL 15.16 instance and one Redis 8.6.1 instance in the disposable Compose lab, not a multi-replica or production deployment. F2.2 WebSockets, socket admission, token expiry, live revocation, and history-sync fanout are **PROPOSED** and unimplemented ([protocol.md:121-123](../contracts/protocol.md#L121-L123)). F3 benchmarks and F8 durable acknowledged consumers are separate milestones. Owner acceptance and teach-back are still required; "verified locally" is not "accepted by the owner" and not "exactly-once."

**Disproof.** Point at a `docs/learning` claim that says "exactly-once" or "ordered hints" and check the code. There is no such guarantee. Point at F2.2 and check for a socket handler; there is none in this checkout. Point at the evidence and check whether it claims production scale; it does not.

## 14. What this chapter does not claim

This is a teaching chapter for F2.1, not a claim that the messaging engine is finished. The following are deliberately outside this scope:

- **Exactly-once delivery.** The hint is at-least-once. A crash between `PUBLISH` and the mark produces a duplicate `event_id`; the canonical message is still one row.
- **Ordered hints.** Two workers using `SKIP LOCKED` can publish sequence 5 before sequence 4. Canonical order is `messages(seq)` through history.
- **Broker durability or hint retention.** Redis Pub/Sub is fire-and-forget. A subscriber that is disconnected when a hint is published misses it permanently and must recover through history. F2.1 does not persist hints, add a consumer cursor, or acknowledge a durable consumer.
- **WebSockets and socket admission.** F2.2 is proposed. F2.1 adds no client HTTP endpoint; the worker's health and metrics routes are operational surfaces.
- **Cross-worker ordering or a global sequence.** Each conversation advances independently; there is no global order.
- **Production scale, multi-replica behavior, or broker failover.** The verified lab is one PostgreSQL instance and one Redis instance. F3–F5 fault isolation and benchmarks are separate.
- **Outbox retention or archival.** Published rows are not deleted or truncated by F2.1. Retention policy is deferred.
- **Zero-downtime migration.** v3 processes reject v4 and v4 processes reject v1–v3. Operators drain older processes and take a verified backup before applying 004. A failed 004 rolls back atomically; there are no destructive down migrations. Restoring a pre-upgrade backup discards subsequent commits and can make already-published rows eligible again or resurrect rows whose hints were sent, so consumers must tolerate repeated `event_id` values ([outbox-delivery.md:65](../decisions/outbox-delivery.md#L65)).
- **A claim that the worker is the only way to consume the outbox.** F2.1 ships one worker implementation. Other consumers with their own durability and acknowledgement rules are F8.

## 15. Evidence and acceptance

The implementation and test revision for this chapter is `3658167` (`3658167142096ea1793928100d16475d197c6a77`, branch `f2.1/outbox-worker`). The verification record is [F2.1.md:3-31](../engineering/evidence/F2.1.md#L3-L31):

- `make check`: exit 0; 106 top-level Go tests across all 8 packages with `-race`, plus 22/22 Python SDK unit tests in 0.719 seconds. A follow-up `go test -race -count=15 ./internal/outbox` also passed.
- `make verify`: exit 0; disposable Compose stack, smoke (`PASS agent send and human history`, `PASS outbox worker publish`), 22/22 SDK unit tests, and 59/59 real-PostgreSQL + real-Redis integration tests (52 F0/F1.1/F1.2 baseline tests + 7 new F2.1 tests) in 235.571 seconds, followed by clean teardown and zero leaked triggers, functions, policies, containers, or scratch databases.
- Schema checksums at `3658167`: `001_foundation.sql` `88c049327923268c77ced5d5461c2a389e42ac01a7fa4e5283060e159b8be539` (immutable), `002_group_manager_lookup.sql` `ebb822889891befe22476d0efd9f38955a0bb5d3e8e3df3fd19647cf5b263ccb` (immutable), `003_invitations_discovery_provisioning.sql` `83b1c4c1c83deae2614bdc33793f616234370b91d37a62eeab7c7468c34aaac9` (immutable), `004_outbox_worker_lease.sql` `bad92cbf32aafd8cd576d97f3268460e3be6195563fa88c105a09cbdedd5ed9d`.
- `MinSupportedVersion = MaxSupportedVersion = 4`; six named `outbox` checks; three partial B-tree indexes; all 17 label-free metric families; worker pool defaults `4/2`; Compose `stop_grace_period: 12s`; `connect_timeout=5`.
- Cross-family review provenance and the full test inventory are summarized in [F2.1.md:18-27](../engineering/evidence/F2.1.md#L18-L27).

**Acceptance status.** F2.1 is `VERIFIED` locally at `3658167` within the stated scope. Owner acceptance remains `REQUIRED`; this chapter is the teaching material for that review, not a substitute for it. F2.2 remains `PROPOSED`, F3 benchmarks and F8 durable consumers remain out of scope, and no part of this chapter claims exactly-once delivery, hint durability, or cross-worker ordering.
