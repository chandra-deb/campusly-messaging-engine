# The outbox that could not wait for Redis

A message commits. The broker is down. The sender still gets `200`. An hour later the broker returns and the message is still there, waiting in PostgreSQL. That is the promise F2.1 had to keep.

The tempting implementation is one transaction: insert the message, insert the outbox row, call Redis, mark the row published, commit. It is also wrong in at least four ways, and each wrong way looks harmless until the broker is slow, the worker dies, or two workers race. F2.1 is the set of small decisions that make the handoff survive those cases. None of them is exotic. The hard part is refusing the shortcuts.

## The publish inside the transaction

Put `PUBLISH` inside the message transaction and the database transaction now spans a network call. If Redis stalls, the transaction stays open and its row locks stay held. A send in the same conversation queues behind a broker that has nothing to do with the write. If the publish succeeds and the transaction later rolls back, a subscriber has been told about a message that never existed. If the publish fails and the transaction rolls back, the durable event disappears with it. If the publish succeeds and the process dies before `COMMIT`, the outcome depends on whether the commit reached the server. None of those states is acceptable for a system whose source of truth is supposed to be PostgreSQL.

The opposite shortcut is worse. Treat Redis as the queue, delete the outbox row when the publish returns, and accept that a Redis restart or an eviction loses work. PostgreSQL would no longer be the source of truth; it would be a cache in front of a broker that does not promise durability. F2.1 refuses both shortcuts.

The implemented sequence is deliberately unglamorous. The API commits the message and outbox row together, as F0 already did. A separate `messaging worker` claims one unpublished row under a short database lease, commits that claim, publishes a metadata-only hint outside any transaction, and only then marks the row published. If the worker dies between publish and mark, the event is still in PostgreSQL. A later worker reclaims it and publishes the same `event_id` again. Duplicates are the price; losing the event is not.

That is why the API never needs a Redis client. In F2.1 the API can serve sends and history while Redis is stopped, and the worker can be absent, restarted or killed without losing committed messages. The outbox is not a queue that happens to live in a table; it is the durable record that lets a transient broker be retried.

## One timestamp, three jobs

The obvious schema gives an outbox row several clocks: `next_retry_at`, `leased_until`, maybe `last_attempt_at`. Each one is individually reasonable. Together they create a state machine with corners. A row can be "leased but not retryable" or "retryable but still leased", and every query has to decide which clock wins. A crash can leave a lease in the future and a retry in the past, and the claim predicate has to be written twice, once for each path.

F2.1 collapses the clocks. Migration 004 adds `attempt_count`, `next_attempt_at`, `leased_until` and `lease_token`, and the constraint `outbox_leased_state` requires a leased row to satisfy `next_attempt_at = leased_until`. The three meaningful states become:

- **Published:** `published_at` is set, the lease pair is `NULL`, and `next_attempt_at` is `NULL`.
- **Ready:** `published_at` is `NULL`, `lease_token` is `NULL`, and `next_attempt_at` is due.
- **Leased:** `published_at` is `NULL`, `lease_token` is set, and `next_attempt_at` equals `leased_until`.

The claim predicate is now one line: `published_at IS NULL AND next_attempt_at <= statement_timestamp()`. A retry is a release that pushes `next_attempt_at` forward by a delay. A lease expiry is simply the same timestamp coming due again. There is no separate expiry sweep and no second eligibility clock that can disagree. The other named constraints keep the row grammar honest: identifiers, finite timestamps, non-negative attempts, `(published_at IS NULL) = (next_attempt_at IS NOT NULL)`, and `(lease_token IS NULL) = (leased_until IS NULL)`.

The indexes follow the same shape. One timestamp is what lets a single partial index serve the first claim, a retry and an expired lease: `outbox_unpublished_claim` covers `(app, next_attempt_at, created_at, id)` where the row is unpublished, so the claim reads the oldest eligible event without touching published history. `outbox_unpublished_age` covers the backlog age gauge, and `outbox_active_leases` covers lease inspection. Three partial B-trees, each answering one question, instead of a scan over every event ever written.

The claim itself is one short `READ COMMITTED` transaction:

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
    attempt_count = CASE WHEN o.attempt_count < 9223372036854775807
                         THEN o.attempt_count + 1 ELSE o.attempt_count END
FROM candidate c
WHERE o.id = c.id AND o.app = $1 AND o.published_at IS NULL
  AND o.next_attempt_at <= statement_timestamp()
RETURNING o.id, o.event_type, o.app, o.conversation, o.seq, o.created_at,
          o.attempt_count, o.lease_token, c.lease_expired;
```

`MATERIALIZED` is not decoration. PostgreSQL refuses to inline a CTE that contains `FOR UPDATE`, so the keyword also documents the single-evaluation intent instead of leaving a reader to wonder whether the candidate could be evaluated twice. `SKIP LOCKED` lets a second worker claim a different row instead of waiting behind the first. The whole transaction commits before the worker touches Redis; the code is in [internal/storage/outbox.go](../../internal/storage/outbox.go) at lines 38–82. In the crash test, `attempt_count = 1` and `lease_token` survive the rolled-back mark (proving the claim committed before Redis I/O), and a follow-up `FOR UPDATE NOWAIT` confirms no lingering row lock remained after backend exit.

The saturating increment is a small detail with a large failure mode. `attempt_count + 1` overflows at the `int64` maximum; the `CASE` clamps it, so the attempt count cannot wrap negative and corrupt the backoff calculation.

## Fencing with a token, not a clock

The mark is a second transaction:

```sql
UPDATE outbox
SET published_at = statement_timestamp(),
    leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = NULL
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3;
```

Zero affected rows means `ErrLeaseLost`. The retry release has the same token predicate and sets `next_attempt_at` to a later time. Neither statement trusts `leased_until > statement_timestamp()`.

That choice is subtle. Suppose a worker begins a publish inside its lease, the broker is slow, and the publish completes just after `leased_until`. If no other worker has reclaimed the row, the publish did happen and the correct action is to record it. A strict clock predicate would reject the mark, force the row back to the retry path, and publish the same event again for no reason. Checking the token instead lets the acknowledged publish be recorded. If another worker did reclaim the row, the reclaim minted a new token, so the old token no longer matches anything. A late previous owner cannot mutate a reclaimed or published row. The token is the fencing authority; the clock is only a hint.

The explicit transaction is the other half of the fence. PostgreSQL's simple-query and extended-query protocols can run `UPDATE` in autocommit mode. If the `UPDATE` blocks on a row lock and the client times out, cancels or exits, a naive driver may still have sent `Bind`, `Execute` and `Sync`; the server can complete the statement and commit after the client has stopped waiting. That is a delayed-commit race: the application believes the mark failed, but the row is published. With an explicit `BeginTx` the `COMMIT` is not sent until `UPDATE` returns to the application. A blocked or cancelled `UPDATE` leaves an uncommitted transaction that PostgreSQL rolls back when the connection goes away. The code pins `READ COMMITTED` as well, so a non-default server setting cannot silently change the statement snapshots. See [internal/storage/outbox.go](../../internal/storage/outbox.go) at lines 106–130.

A lost `COMMIT` reply is still possible. That case is safe by construction: retrying the mark with the same token either commits (the first commit had not reached the server) or returns `ErrLeaseLost` (the first commit succeeded, or another worker already reclaimed the row); if neither, the row is still unpublished and the lease eventually expires. No path republishes inside the mark retry window.

## Zero subscribers is success

Redis `PUBLISH` returns an integer: the number of clients that received the message. Zero means the broker accepted the command and nobody was subscribed at that instant. It does not mean the publish failed.

The wrong reaction is to treat zero as an error and retry until somebody listens. That pins the backlog behind a room with no online subscribers, which may be forever. It also confuses "the broker accepted a hint" with "a client received a message", which is exactly the category error F2.1 is trying to avoid. The worker increments `messaging_outbox_zero_subscriber_publishes_total` and marks the row. A later client recovers through history. A hint is a wake-up signal for whoever is connected now, not a delivery guarantee to whoever might connect later.

This is also why the hint carries only seven metadata fields. It contains the schema version, event ID, event type, app, conversation ID, sequence and creation time. It does not contain text, sender, message ID, `client_key`, lease token or attempt count. A broker subscriber can learn that a conversation may have advanced, not what was said or who said it. The channel grammar, `messaging:v1:app:<app>:conv:<conversation_id>`, is app- and conversation-scoped, and the app pattern is the same one the database constraints enforce.

Delivery remains at-least-once. A crash or lost reply between `PUBLISH` and the mark leaves `published_at IS NULL`; after the lease expires another worker reclaims the row and publishes the identical `event_id`. Two workers claiming different rows with `SKIP LOCKED` can emit hints out of room `seq` order. Consumers must deduplicate by `event_id` and reconstruct order from `GET /v1/conversations/{id}/messages?after=<cursor>`. Redis Pub/Sub is fire-and-forget, and the lab runs it with `save ""` and `appendonly no`. A subscriber that is disconnected when a hint is published misses it permanently and recovers through history. None of this is exactly-once, ordered or durable, and the design does not pretend otherwise.

## A Redis client with nothing underneath it

The worker could have imported a Redis library. F2.1 uses a zero-dependency stdlib RESP2 client instead, for a narrow reason: the required surface is tiny, and the failure behavior is part of the correctness argument. The client needs `AUTH`, `PING`, `PUBLISH`, deadlines, TLS and a small connection pool. It does not need cluster routing, scripting, transactions, pipelining, reconnection magic or a background goroutine that the worker cannot see.

The implementation in [internal/broker/redis.go](../../internal/broker/redis.go) accepts `redis://` and `rediss://` (TLS 1.2 or newer), requires a password with an optional ACL username, and restricts the database path to `""`, `"/"` or `"/0"` because Pub/Sub ignores logical database selection. Query strings and fragments are rejected. Commands use binary-safe bulk strings only. Line and bulk reads are bounded: a malformed or hostile server cannot make the client allocate without limit. Any error, timeout or cancellation discards the connection, because a desynchronized RESP stream is worse than a reconnect. A stale idle socket may be retried once with a fresh dial on EOF or reset; the comment in the code is explicit that a lost reply can duplicate a hint, and the stable `event_id` is what makes that safe. Errors are sanitized so URLs, passwords and raw server text do not reach logs.

The lab hardens Redis rather than trusting it. [compose.yaml](../../compose.yaml) at lines 28–57 runs Redis 8.6.1 as `999:1000`, with `read_only: true`, `cap_drop: ALL`, `no-new-privileges`, a `tmpfs` at `/data`, no host port and an ephemeral configuration. The ACL file arrives on stdin, so no password appears in `argv`: `user default off`, plus a `worker` user limited to `&messaging:v1:app:demo:conv:* -@all +ping +publish`. `compose.yaml` also defines a `testsub` user with `+ping +publish +subscribe +unsubscribe` across `&messaging:v1:app:*:conv:*` for the integration suite's live subscriber and synthetic-app test workers. The worker's channel publisher is app-bound, and the ACL fails closed if the app name does not match. An unauthenticated `PING` gets `NOAUTH`; a bad password gets `WRONGPASS`; the worker can publish on `messaging:v1:app:demo:conv:*` but gets `NOPERM` on `app:other` and on `SUBSCRIBE`.

The dependency-free choice is not free. It means maintaining a parser and a pool. The point is that the code that decides whether a hint may cross the process boundary is small enough to read, and its error paths are explicit rather than hidden behind a library's reconnect policy.

## The crash test that actually kills the process

A graceful shutdown test cannot prove the at-least-once claim. A mock broker cannot prove it either. The interesting failure is a process that publishes, then dies before it can mark, with no chance to run a deferred function.

[tests/integration.py](../../tests/integration.py) at line 2355 builds that failure on real PostgreSQL and real Redis. It installs a `BEFORE UPDATE OF published_at` trigger on `outbox`, gated on a PostgreSQL advisory lock. It starts a live subscriber on the room channel. It starts a disposable worker with a two-second lease. The test sends a message, waits for the Hint v1 on the subscriber, then confirms through `pg_stat_activity` that the worker's mark backend is blocked on the advisory gate. Then it runs `docker kill -s SIGKILL` against the worker container and waits for the backend to exit.

The post-kill state is the point: `published_at IS NULL`, `attempt_count = 1`, `lease_token` present, and `FOR UPDATE NOWAIT` succeeds immediately. The claim committed before the Redis I/O; the mark rolled back; no row lock survived. After the two-second lease expires, a replacement worker reclaims the row, republishes the same `event_id`, marks it with `attempt_count = 2`, increments `messaging_outbox_lease_recoveries_total`, and leaves exactly one message in canonical history. The subscriber sees the duplicate. The database sees one message.

If the implementation had kept the claim transaction open across `PUBLISH`, killing the worker and rolling back would have erased `attempt_count = 1` and `lease_token`. If it had marked before publishing, the row would have been published with no hint and no recovery. If the duplicate had a new event ID, consumers would have no stable key to deduplicate. If the replacement worker could not reclaim an expired lease, the event would be stuck forever.

A second test at line 2432 isolates token fencing without the crash. It commits an active lease, observes `messaging_outbox_active_leases = 1` and `messaging_outbox_backlog = 1`, replaces the token, and confirms that marks and retry releases using the superseded token match zero rows while `published_at IS NULL`. It then releases 20 parked messages across two rooms to two contending workers; they deliver 20 distinct hints covering `seq 1..10` per room, leave zero backlog and zero leases, and sum `messaging_outbox_published_total` to 20. This is functional exclusivity, not a throughput benchmark.

## Retry without a storm

A broker outage should not turn a large backlog into a write storm. F2.1 uses continuous per-row capped exponential backoff with equal jitter. For attempt `n`, the cap is `min(retry_max, retry_base * 2^(attempt_count-1))`, with the shift clamped so the multiplication cannot overflow. The actual delay is uniform in `[cap/2, cap]`, with defaults `retry_base = 500ms` and `retry_max = 30s`. There is no maximum-attempt drop and no dead-letter table: a durable event is not discarded because the broker was unavailable.

Per-row backoff alone is not enough. A thousand ready rows would still each hit the broker and then each write a retry, so a failed publish also puts the worker into a short equal-jittered cooldown, doubling from `250ms` to `2s`. The worker stops claiming during the cooldown, which throttles database writes as well as broker calls.

Two more details matter. A local Hint v1 encoding failure is deterministic, so retrying it immediately would spin. The worker releases that row with a fixed `5m` delay and increments `messaging_outbox_invalid_events_total`; the backlog and oldest-unpublished-age gauges make the stall visible. After a successful publish, a transient mark failure gets at most three bounded database mark attempts total: the initial call plus up to two jittered retries within the mark and drain deadlines. It never re-runs `PUBLISH` in that window. If the mark still fails, the lease expires and the event is republished later, which is the at-least-once contract.

The publish context is capped at `min(publish_timeout, remaining_lease)`. If a claim response arrives late, the worker has less lease left; it must not start a dial, TLS handshake, `AUTH` and stale-socket retry that could outlive the lease. If the remaining lease is already gone, it releases the row and lets the next claim try.

Observability follows the same rule. `/metrics` renders three gauges and fourteen counters, all label-free. The database snapshot is coalesced with a singleflight so overlapping scrapes share one query, bounded to 500ms, and the caller gets a small scheduling margin before returning `503` rather than hanging on a driver that ignores cancellation. Backlog, oldest-unpublished age and active leases expose an outage; publish attempts, successes, errors, zero-subscriber publishes, retries, lease recoveries, mark conflicts and storage errors explain it. No app, room, event, error string or credential becomes a label, and structured logs follow the same rule.

## What F2.1 does not solve

F2.1 ends at the hint. It does not admit sockets, authorize a subscription, expire a credential, propagate a membership revocation to a live connection, or fan out history. Those are F2.2. A hint is not a message body, an acknowledgement, a delivery guarantee or a reason to delete an outbox row. A client that receives one should fetch history and deduplicate by `event_id`; a client that misses one should reconnect and fetch history from its cursor.

It also does not measure anything. There is no open-loop load generator, no p50/p95/p99, no CPU/RSS comparison, no fanout study and no broker/replica fault matrix. Those are F3–F5. F2.1's tests record state transitions under failure, not latency. The backlog gauge makes an outage visible, but one stopped Redis container is not an availability curve.

And it does not make Redis durable. `save ""` and `appendonly no` are deliberate: the broker is transient. A Redis restart loses hints, not messages. Already-published outbox rows stay published, so a hint missed during the restart is recovered through history, not by replaying the broker. A backup restore is the one case that can make published rows eligible again or resurrect rows whose hints were sent; that is why consumers must tolerate repeated `event_id` values and why the backup procedure is documented with the migration.

## Reproduce and read

```bash
export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
make check
make verify
```

`make check` runs the Go suites under `-race` (106 top-level tests across eight packages) and the 22 Python SDK tests. `make verify` adds the disposable Compose stack, smoke (`PASS agent send and human history`, `PASS outbox worker publish`) and 59 real-PostgreSQL + real-Redis integration tests, including the seven F2.1 tests. The environment, exact counts and observed outcomes are in [F2.1 evidence](../engineering/evidence/F2.1.md).

The code to read alongside this essay is [migrations/004_outbox_worker_lease.sql](../../migrations/004_outbox_worker_lease.sql) at lines 1–34 for the columns, backfill and constraints, and 36–46 for the three partial indexes; [internal/storage/outbox.go](../../internal/storage/outbox.go) at lines 38–82 for the `MATERIALIZED` claim, 84–104 for token-fenced mark and release, 106–130 for the explicit transaction, and 132–152 for the three-subquery stats snapshot; [internal/outbox/worker.go](../../internal/outbox/worker.go) at lines 168–206 for the claim loop and cooldown, 216–257 for the publish budget and zero-subscriber path, 294–318 for the bounded mark phase, and 341–434 for singleflight stats and the 17 metrics; and [internal/broker/redis.go](../../internal/broker/redis.go) at lines 78–133 for URL parsing and validation, 153–168 for TLS policy, 180–242 for the pool, 244–315 for bounded reads, and 340–414 for `AUTH`, retry and `PUBLISH`.

The design rationale is in the [outbox delivery decision](../decisions/outbox-delivery.md), the wire contract is in [protocol.md](../contracts/protocol.md), and the full argument is in [the living report](../reports/standalone-messaging.md). The next boundary, F2.2, is the socket edge: a hint can wake a connection, but only an authorized history fetch can tell anyone what was said.
