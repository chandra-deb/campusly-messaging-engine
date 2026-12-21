# Chapter 10 — Six Ways A Doorbell Breaks An AI Worker, And The Durable Stream Beneath It

> **Field guide, Chapter 10.** Prerequisite: [Chapter 3, the outbox worker and Redis hints](03-outbox-worker-and-redis-hints.md), [Chapter 4, the live edge and WebSocket reconnect](04-live-transport-and-websocket-edge.md), and [Chapter 7, engine readiness and Schema v5](07-engine-readiness-and-schema-v5.md). This chapter reads the F8 implementation at checkout `cd74a36` (`cd74a3656c672a5a7804318d7d84eb5a175f2a83`) on branch `f8/durable-event-consumption`. Every Go, SQL, Python SDK and integration-test `file:line` citation in this chapter matches `cd74a36`.
>
> **Status, stated honestly.** F8 is **IMPLEMENTED, TESTED, and VERIFIED locally** at `cd74a36`. Verification evidence for this revision is recorded in [F8 evidence](../engineering/evidence/F8.md) at revision `cd74a36`; this chapter deliberately does not restate exact `make verify` timings or test counts. Local verification is not owner acceptance, and this chapter claims no owner acceptance, teach-back, remote push, publication or benchmark result.
>
> **Companion documents.** [Schema v6 durable-consumer decision](../decisions/durable-consumers.md), [messaging protocol including Schema v6](../contracts/protocol.md), [F8 evidence](../engineering/evidence/F8.md), [live edge chapter](04-live-transport-and-websocket-edge.md), [living technical report](../reports/standalone-messaging.md), and the companion essay [A hint is not a durable task](../blogs/hint-vs-durable-task.md).

## 1. The story: six traps between a doorbell and a durable task

Chapters 1–9 built a human-oriented messaging engine: sends commit in PostgreSQL, an outbox worker publishes a metadata-only `message.created.v1`/`message.redacted.v1` hint through Redis Pub/Sub, and the WebSocket edge wakes an H5 browser that fetches canonical history. That design is deliberately a **doorbell**. The browser is online or it reconnects and catches up from its per-room cursor; a lost hint costs latency, not the message. Chapter 7 then made an AI-facing action possible: an agent principal can send, be mentioned, and be a group manager.

F8 asks a different question: how does an automated `agent` consumer — `campusly-ai-engine` is the first intended caller — survive a crash halfway through multi-second inference without missing a room event or acting on revoked access? The tempting answer is "point the existing hint worker at agents." Six concrete traps show why that fails, and Schema v6 places a precise boundary around each one. The six scenes are real failure modes in this checkout, not hypotheticals.

**Trap 1 — The hint was never a task.** The F2.1/F2.2 hint path is a single-shot wake-up over ephemeral Redis Pub/Sub. `outbox.published_at` is global: a publish attempt marks the row published even when **zero** Redis subscribers are connected ([durable-consumers.md:11](../decisions/durable-consumers.md#L11)). The outbox has no monotonic app-wide ordering key across `(conversation, seq, event_type)` — its natural key is room-local — and its `DeleteGroup` path hard-deletes the room's outbox rows along with the room ([conversations.go:350-355](../../internal/storage/conversations.go#L350-L355)). It also carries no per-principal routing headers. A human client that missed a hint fetches history when it reconnects; a headless agent in hundreds of rooms has no such implicit loop, and treating a Redis publish as delivery would silently lose work on every worker crash or broker blip. Schema v6 therefore adds a **separate durable stream** (`app_event_streams`, `durable_events`, `durable_event_targets`, `consumer_subscriptions`, `consumer_deliveries`) and one column (`members.joined_seq`) in an append-only migration while leaving `outbox` and Hint v1 to their original job ([006_durable_consumers.sql:1-9](../../migrations/006_durable_consumers.sql#L1-L9), [durable-consumers.md:11](../decisions/durable-consumers.md#L11)).

**Trap 2 — PostgreSQL's `READ COMMITTED` MVCC sequence-visibility gap.** The obvious durable design gives each event a `BIGSERIAL`/`IDENTITY` `event_seq` at insert time. Sequence allocation is non-transactional: transaction A can allocate `101` and stay open while transaction B allocates `102`, commits, and a scanner records "I have processed through 102." When A commits later, naive scanners never go backward and event `101` is lost forever. The obvious fix is worse for throughput: keep a single per-app counter row and update it inside every `Send` under `FOR UPDATE`, which serializes **every room in the app** onto one global hot lock and violates the Domain A/Domain B lock separation. Schema v6 uses a **two-stage commit-visible sequencer**: hot writers append `durable_events` rows with an identity `insert_order` and `event_seq = NULL` inside their existing room transaction, taking no new global lock; a separate short transaction (`SequenceDurableEvents`) assigns contiguous `event_seq` values to already-committed rows, in `insert_order ASC` order, only after locking `app_event_streams` ([006_durable_consumers.sql:32-46](../../migrations/006_durable_consumers.sql#L32-L46), [consumers.go:361-491](../../internal/storage/consumers.go#L361-L491)). An uncommitted row is invisible to the sequencer and stays `NULL` until its own commit; a later pass gives it the next contiguous `event_seq`. There are no gaps and no lost late commits. Because every writer inside one conversation already serializes on `conversations(app, id) FOR UPDATE`, an earlier event in that room always commits with a smaller `insert_order` strictly before a later event can acquire the room lock, so per-conversation order is exact even though `event_seq` is commit-visible order rather than wall-clock order across rooms ([durable-consumers.md:13-23](../decisions/durable-consumers.md#L13-L23)).

**Trap 3 — Noisy neighbors, stale lifecycles and pre-join leaks.** If a consumer subscription scans a single global `event_seq` range across all rooms, one chatty room with 50,000 events starves an agent interested in two quiet rooms: every lease walks the chatty room's range and returns little or nothing for the subscriber. Copying every event to every member at write time has the opposite cost — fan-out amplification for large groups and no way to hide history from members who join late. Schema v6 instead materializes lazily into `consumer_deliveries` using indexed **sparse-room branches** driven from the agent's own memberships and targets: the content branch drives from `members_principal_inbox (app, principal, conversation)` into the partial index `durable_events_room_stream`, while the lifecycle branch drives from `durable_event_targets (app, principal, insert_order)`. Matching rows are ordered by `event_seq` and limited to 500; when fewer than 500 match, `scan_seq` jumps directly to `last_event_seq` in one indexed step, skipping tens of thousands of unrelated room events in O(matched) ([006_durable_consumers.sql:89-91](../../migrations/006_durable_consumers.sql#L89-L91), [006_durable_consumers.sql:97-108](../../migrations/006_durable_consumers.sql#L97-L108), [consumers.go:806-885](../../internal/storage/consumers.go#L806-L885)). Two temporal boundaries stop stale replay: every content check enforces `e.seq > m.joined_seq` so messages sent before a member joined — or while they were absent between leave and re-add — are never delivered ([006_durable_consumers.sql:11-13](../../migrations/006_durable_consumers.sql#L11-L13), [conversations.go:272-287](../../internal/storage/conversations.go#L272-L287), [members.go:72-99](../../internal/storage/members.go#L72-L99), [invitations.go:268-284](../../internal/storage/invitations.go#L268-L284)), and lifecycle events (`member.added.v1`, `member.removed.v1`, `conversation.deleted.v1`) materialize only for `e.event_seq > GREATEST(scan_seq, created_head_seq)`, where `created_head_seq` is the sequenced head at subscription creation or explicit reset ([consumers.go:558-597](../../internal/storage/consumers.go#L558-L597), [consumers.go:832-847](../../internal/storage/consumers.go#L832-L847)). Ancient pre-subscription removals and deletions are not replayed out of context.

**Trap 4 — `EvalPlanQual` cursor jumps, backoff inversions and requeue collisions.** A subscription has to enforce per-conversation FIFO while letting unrelated rooms proceed in parallel, and its `ack_seq` must be a contiguous watermark, never a count that skips a hole. Three bugs break a naive implementation. First, computing `ack_seq` inside the same statement that updates deliveries invites PostgreSQL `READ COMMITTED` `EvalPlanQual` re-evaluation against a stale subquery snapshot; two concurrent acks can jump `ack_seq` past an unacked delivery. Schema v6 locks `consumer_subscriptions(app, id) FOR UPDATE` in its own statement before touching deliveries and computes `ack_seq` in a fresh later statement: `MIN(event_seq) - 1` over `pending`/`leased` rows that are **not** `requeued_from_terminal`, falling back to `scan_seq`, then `ack_seq = GREATEST(ack_seq, candidate)` ([consumers.go:729-746](../../internal/storage/consumers.go#L729-L746), [consumers.go:1204-1212](../../internal/storage/consumers.go#L1204-L1212)). Second, a naive lease query that simply orders all ready pending rows `event_seq ASC LIMIT n` lets a newer event in a room overtake an earlier event that is in retry backoff (the earlier row's `next_attempt_at` is in the future), violating room FIFO. Schema v6 computes `room_heads` with `DISTINCT ON (conversation) ... ORDER BY conversation, event_seq ASC`, excludes `busy_rooms` that already have an active lease, and only **after** choosing each room's head tests `state = 'pending' AND next_attempt_at <= statement_timestamp()`. A backed-off head therefore blocks later events in its own room while every other room still leases in parallel ([consumers.go:954-992](../../internal/storage/consumers.go#L954-L992)). Third, a requeued quarantined delivery can carry an older `event_seq` that coexists with a newer active lease in the same room. The partial unique index `consumer_deliveries_one_active_lease` forbids two active leases per `(subscription, conversation)` in SQL ([006_durable_consumers.sql:243-245](../../migrations/006_durable_consumers.sql#L243-L245)); `busy_rooms` keeps the requeued row pending until the active lease ends; and `requeued_from_terminal = true` keeps that retry out of the `ack_seq` watermark calculation so it can neither stall nor rewind the primary cursor, even when it is eventually leased behind the newer work ([006_durable_consumers.sql:197](../../migrations/006_durable_consumers.sql#L197), [consumers.go:1567-1578](../../internal/storage/consumers.go#L1567-L1578), [consumers.go:729-746](../../internal/storage/consumers.go#L729-L746)).

**Trap 5 — Option A live hydration and the copied envelope.** The durable stream must survive 7-day event retention without pinning retention to the slowest consumer, and it must re-authorize every lease because membership can change between the send and the agent's next poll. The tempting Option B copies message bodies and metadata into each delivery at materialization time; that both duplicates user content and lets a recalled message leak from the old copy. Option A copies **only immutable routing headers** (`event_seq`, `event_id`, `event_type`, `conversation`, `conversation_kind`, `seq`, `message_id`, `sender`, `reply_to_seq`, `mentions`, `event_created_at`) — never `body` or `metadata` — so `durable_events` can be swept after 7 days while already-materialized `pending`/`leased`/`quarantined` rows remain resolvable ([006_durable_consumers.sql:157-213](../../migrations/006_durable_consumers.sql#L157-L213), [durable-consumers.md:50-51](../decisions/durable-consumers.md#L50-L51)). Every lease hydrates candidates in one MVCC snapshot joining live `conversations`, `members` and `messages`: missing conversation or message becomes terminal `deleted`; lost membership or `seq <= joined_seq` becomes terminal `revoked`; otherwise the row is leased with a fresh UUID `lease_token` and a live `message` payload. When `messages.redacted_at IS NOT NULL`, the hydrated message is the standard tombstone `{id, seq, sender, created_at, redacted_at}` with no `text`, `reply_to_seq`, `mentions` or `metadata`, so fields copied into the delivery envelope for routing can never leak a recalled body ([consumers.go:1023-1048](../../internal/storage/consumers.go#L1023-L1048), [messages.go:98-115](../../internal/storage/messages.go#L98-L115)). Revoked or deleted heads are immediately re-selected (up to 10 bounded rounds) so terminal rows never block later lifecycle events in the room such as `member.removed.v1` or `conversation.deleted.v1` ([consumers.go:1104-1139](../../internal/storage/consumers.go#L1104-L1139)).

**Trap 6 — Fail-closed retention, silent cursor resets and uncertain retries.** Retention sweeps can easily create the sequence gap Trap 2 fought to avoid: deleting one old event in the middle of the stream leaves a hole that `ack_seq` can never cross honestly. `SweepDurableEvents` locks `app_event_streams FOR UPDATE`, drains sequencing first, then computes the **contiguous expired prefix**: `COALESCE((SELECT MIN(event_seq) - 1 FROM durable_events WHERE app=$1 AND event_seq IS NOT NULL AND created_at >= cutoff), last_event_seq)`. If the earliest unexpired event is `seq = 2`, only prefix `1` is eligible even if `seq = 4` is old, and `trim_seq` advances only to the actual maximum deleted `event_seq` in the same transaction; a late-committed out-of-order timestamp cannot punch a hole ([consumers.go:1641-1711](../../internal/storage/consumers.go#L1641-L1711)). `LeaseDeliveries` takes `app_event_streams FOR SHARE` so the sweep's `FOR UPDATE` cannot delete under an in-flight scan, then fails closed when `scan_seq < trim_seq` with `410 {"error":"cursor_expired"}` **without modifying `scan_seq`** ([consumers.go:776-791](../../internal/storage/consumers.go#L776-L791), [api.go:681-689](../../internal/httpapi/api.go#L681-L689)). Ack, nack and extend stay allowed during the gap so a worker can finish draining in-flight leases before an operator or explicit client decision calls `POST /v1/subscriptions/{sub_id}/reset`; reset deletes every delivery for that subscription (invalidating old lease tokens) and resets `scan_seq`/`ack_seq`/`created_head_seq` to the chosen start mode ([consumers.go:1593-1639](../../internal/storage/consumers.go#L1593-L1639)). The zero-dependency Python SDK refuses to hide any of this: `DurableConsumer` propagates `CursorExpiredError` instead of silently resetting, calls `token_provider()` per outbound operation, and never auto-retries an uncertain `lease`, while the `messaging` module also ships `dedupe_deliveries()` so an agent can persist `(subscription_id, event_id)` in the same transaction as its effects ([messaging.py:100-120](../../sdk/python/messaging.py#L100-L120), [messaging.py:470-486](../../sdk/python/messaging.py#L470-L486), [messaging.py:569-697](../../sdk/python/messaging.py#L569-L697)).

The naive choices and what Schema v6 replaces them with:

| Naive choice | What fails | Schema v6 boundary |
| --- | --- | --- |
| Reuse `outbox`/Redis Hint v1 for agents | Lost on crash/subscriber outage; `published_at` marks zero-subscriber publishes; room-local ordering; no routing headers; `DeleteGroup` hard-deletes rows | Separate append-only `durable_events` + normalized `durable_event_targets`; hints and durable events share one canonical `event_id` |
| `BIGSERIAL` `event_seq` at insert | `READ COMMITTED` late commit is exposed above an uncommitted lower sequence; scanners skip it forever | Two-stage sequencer: hot writers insert `event_seq = NULL`, `SequenceDurableEvents` assigns contiguous commit-visible values |
| One app-wide counter row updated in `Send` | Every room serializes on a new global hot lock | No global lock in Domain A; sequencer runs in its own short transaction under `app_event_streams FOR UPDATE` |
| Scan global `event_seq` range per lease | One noisy room starves all other rooms; O(all events) per lease | Indexed `UNION ALL` driven from membership and target indexes; `scan_seq` jumps to `last_event_seq` in O(matched) |
| Copy body/metadata into deliveries | Duplicates user content; recalled body leaks from old copy; couples retention to consumers | Option A: immutable routing headers only, live MVCC hydration, tombstone on `redacted_at`, membership/join-floor re-check |
| Compute `ack_seq` in the same statement as delivery updates | `EvalPlanQual` stale subquery can jump `ack_seq` past an unacked gap | `consumer_subscriptions FOR UPDATE` in Statement 1; contiguous `ack_seq` computed in a fresh statement |
| Simple `ORDER BY event_seq LIMIT n` lease, or requeue without a fence | Backoff head overtaken by same-room later event; requeue coexists with active lease; watermark stalls/rewinds | `busy_rooms` + `DISTINCT ON` room heads + partial unique active-lease index; `requeued_from_terminal` excluded from watermark |
| Delete arbitrary old events, or auto-reset expired cursors in the SDK | Event-sequence holes; silent skipped history | Contiguous expired prefix, `FOR SHARE` obstacle, fail-closed `410 cursor_expired`, explicit `reset` only |

The chapter is organized as six acts (the six traps above), then diagrams, a code-reading tour, four local drills and eight supervisor questions:

| Act | Question | Boundary |
| --- | --- | --- |
| I | Why can't an ephemeral hint be a durable task? | Separate `durable_events`/targets/subscriptions/deliveries; shared `event_id`; agent-only member scope |
| II | How does a hot writer get contiguous order without a global lock? | `event_seq = NULL` at write, independent three-statement `SequenceDurableEvents` |
| III | How does a quiet agent skip a noisy room and stale history? | Sparse indexed branches, `members.joined_seq`, `created_head_seq`, 500-row batches with O(matched) scan jump |
| IV | How do FIFO, backoff, requeue and `ack_seq` stay airtight? | `room_heads`, `busy_rooms`, partial active-lease index, subscription lock before fresh watermark query |
| V | How does a replayed delivery stay live-authorized and private? | Option A routing-only envelope, live hydration, revoked/deleted terminal states, redaction tombstone |
| VI | What happens when 7-day retention passes a slow cursor? | Contiguous prefix trim, `FOR SHARE`/`FOR UPDATE` fence, `410 cursor_expired`, explicit reset, token rotation and no uncertain retries |

**Invariant summary.**

- **I1 (Separate durable stream).** `outbox` remains the single-shot Redis hint source; `durable_events` carries immutable routing headers (never body/metadata) in five versioned event types; message writes insert both outbox and durable event with the **same UUID `event_id`** only when the outbox insert succeeded; idempotent no-op replays emit nothing. `DeleteGroup` snapshots members, hard-deletes room rows, and appends one targeted `conversation.deleted.v1`.
- **I2 (Commit-visible contiguity).** Hot writers insert `durable_events` rows with `event_seq = NULL`; `SequenceDurableEvents` assigns strictly contiguous `event_seq` values in `insert_order` order after an `EXISTS` check and three separate statements under `app_event_streams FOR UPDATE`. Within a conversation the room lock preserves exact order; across rooms `event_seq` is commit-visible order with no gaps.
- **I3 (Sparse, bounded, join-floored materialization).** Content matches drive from `members` through `durable_events_room_stream` with `e.seq > m.joined_seq`; lifecycle matches drive from `durable_event_targets` with `e.event_seq > GREATEST(scan_seq, created_head_seq)`; both filter by subscription `event_types`; `UNION ALL` orders `event_seq ASC LIMIT 500`, jumping `scan_seq` to `last_event_seq` in O(matched) when fewer than 500 match.
- **I4 (Per-conversation FIFO and contiguous ack).** At most one `leased` row per `(subscription, conversation)` exists via a partial unique index; `busy_rooms` plus `DISTINCT ON` room heads prevent backoff inversion; all mutations lock `consumer_subscriptions FOR UPDATE` before computing `ack_seq = GREATEST(ack_seq, MIN(non-requeued pending/leased event_seq) - 1)` in a fresh statement; requeued retries never stall or rewind the watermark.
- **I5 (Live authorization and privacy).** Every lease hydrates in one MVCC snapshot; missing conversation/message is terminal `deleted`, lost membership or `seq <= joined_seq` is terminal `revoked`, and a redacted message returns exactly the five-field tombstone. Immutable target capture authorizes `member.removed.v1` and `conversation.deleted.v1` without current membership.
- **I6 (Fail-closed retention and client discipline).** `SweepDurableEvents` trims only the contiguous expired prefix and advances `trim_seq` to the maximum deleted `event_seq`; `LeaseDeliveries` fences with `app_event_streams FOR SHARE` and returns `410 cursor_expired` without moving `scan_seq`; active deliveries are never age-swept; `DurableConsumer` propagates expiration, rotates tokens per call, never retries uncertain leases and relies on consumer-owned `(subscription_id, event_id)` deduplication.
- **I7 (Agent-only authority and idempotent subscription lifecycle).** All 11 `/v1/subscriptions*` routes require scope `events:consume` **and** `kind == "agent"` before path/body validation; `service`/`human` always get `403 scope_denied`; callers cannot name a `principal`; `scope_kind` is `member` only in F8; one member subscription per `(app, principal)` is enforced in SQL; identical create replays return `200`, mismatches `409 key_conflict`, and foreign subscription IDs return `404 unavailable`.

## 2. The diagrams

### 2.1 Two paths from one committed write

```mermaid
flowchart LR
    subgraph DomainA["Domain A: room writers"]
        W["Send, RedactMessage, Create, Join, Leave, AddMember, RemoveMember, AcceptInvitation, DeleteGroup"]
        LOCK["conversations app, id FOR UPDATE"]
        OUT["outbox row: shared event_id"]
        DEV["durable_events: insert_order assigned, event_seq NULL"]
        TGT["durable_event_targets"]
        MSG["messages, conversations, members tables: live MVCC read"]
        W --> LOCK
        W --> OUT
        W --> DEV
        DEV --> TGT
    end
    subgraph DomainB["Domain B: stream sequencer and consumer side"]
        SEQ["SequenceDurableEvents"]
        APP["app_event_streams: last_event_seq, trim_seq"]
        SUB["consumer_subscriptions: scan_seq, ack_seq, created_head_seq"]
        DEL["consumer_deliveries: routing headers only, no body or metadata"]
        LEASE["LeaseDeliveries: sparse materialization and live hydration"]
        SWE["SweepDurableEvents"]
        SWD["SweepTerminalDeliveries"]
        SEQ --> APP
        SEQ -->|"assign contiguous event_seq to committed rows"| DEV
        LEASE -->|"FOR SHARE"| APP
        LEASE -->|"FOR UPDATE"| SUB
        LEASE -->|"materialize matched rows"| DEL
        LEASE -->|"hydrate live snapshot"| MSG
        SWE -->|"FOR UPDATE"| APP
        SWE -->|"delete only contiguous expired prefix"| DEV
        SWD -->|"delete terminal rows SKIP LOCKED"| DEL
    end
    OUT -->|"Redis Pub/Sub Hint v1"| EDGE["edge WebSocket"]
    EDGE -->|"wake and history fetch"| H5["human H5 reader"]
    DEL --> SDK["DurableConsumer in Python SDK"]
    SDK -->|"lease_token fenced operations"| ACT["Ack, Nack, Extend"]
    CLI["Client in Python SDK"] -->|"operator or explicit recovery"| OPS["Requeue, Reset"]
    ACT --> SUB
    ACT --> DEL
    OPS --> SUB
    OPS --> DEL
```

Read the two paths as different contracts from the same committed transaction. Redis carries a doorbell to a live human browser; PostgreSQL carries a durable, leased, re-authorizable task to an agent. They meet at one canonical UUID: `outbox.id == durable_events.event_id` for `message.created.v1` and `message.redacted.v1` ([messages.go:219-235](../../internal/storage/messages.go#L219-L235), [messages.go:289-305](../../internal/storage/messages.go#L289-L305)).

### 2.2 Crash before ack, lease reclaim, rotated token and idempotent retry

```mermaid
sequenceDiagram
    autonumber
    participant WA as Worker A
    participant API as HTTP API
    participant DB as PostgreSQL
    participant WB as Worker B
    participant DED as Consumer dedupe table

    WA->>API: POST subscriptions sub_id lease limit 10 visibility_ms 1000
    API->>DB: SequenceDurableEvents, materialize pending rows, UPDATE state leased attempt_count 1 lease_token T1
    DB-->>WA: delivery E1 with lease_token T1
    Note over WA: Worker A crashes before ack
    WB->>API: POST subscriptions sub_id lease after lease expiry
    API->>DB: reclaim expired lease to pending with backoff and last_error_code lease_timeout
    DB-->>WB: 200 empty deliveries while retry backoff is active
    WB->>API: POST subscriptions sub_id lease after backoff elapses
    API->>DB: re-select E1, increment attempt_count to 2, mint fresh lease_token T2
    DB-->>WB: redelivery E1 with attempt_count 2 and lease_token T2
    WB->>API: POST ack E1 with stale lease_token T1
    API-->>WB: 200 results status lease_lost
    WB->>API: POST extend E1 with stale lease_token T1
    API-->>WB: 409 lease_lost
    WB->>DED: look up subscription_id and event_id E1
    DED-->>WB: already processed, skip side effects
    WB->>API: POST ack E1 with lease_token T2
    API->>DB: UPDATE state acked, acked_lease_token T2, clear active lease, advance ack_seq
    DB-->>WB: 200 results status acked
    WB->>API: POST ack E1 again with lease_token T2
    API->>DB: read state acked and acked_lease_token equals T2
    DB-->>WB: 200 results status already_acked
```

The critical state transition on the server is the reclaim step inside `LeaseDeliveries`: a `leased` row past `leased_until` returns to `pending` with bounded equal-jitter backoff when `attempt_count < max_attempts`, or transitions directly to `quarantined` with `last_error_code = 'lease_timeout_exhausted'` when attempts are exhausted ([consumers.go:887-952](../../internal/storage/consumers.go#L887-L952)). On the next lease the row is re-leased with a new token and incremented `attempt_count`. The old token is permanently fenced once the row's state/token changes, while `Ack` still returns `already_acked` for a repeated ack carrying the token recorded in `acked_lease_token` ([consumers.go:1244-1272](../../internal/storage/consumers.go#L1244-L1272)).

### 2.3 `consumer_deliveries` state machine

```mermaid
stateDiagram-v2
    state "pending: attempt_count and next_attempt_at" as Pending
    state "leased: lease_token and leased_until" as Leased
    state "acked: terminal, acked_lease_token kept" as Acked
    state "quarantined: terminal, listable and requeueable" as Quarantined
    state "revoked: terminal, membership or join floor lost" as Revoked
    state "deleted: terminal, room or message gone" as Deleted

    [*] --> Pending: materialized in scan range
    Pending --> Leased: Lease increments attempt_count and mints token
    Leased --> Acked: Ack with matching lease_token
    Leased --> Pending: Nack retry or expired lease reclaimed below max_attempts
    Leased --> Quarantined: Nack quarantine, Nack retry at max_attempts, or expired lease at max_attempts
    Pending --> Revoked: live hydration finds no membership or seq at or below joined_seq
    Pending --> Deleted: live hydration finds missing conversation or message
    Quarantined --> Pending: Requeue resets attempt_count and sets requeued_from_terminal true
    Acked --> [*]: terminal delivery sweep after retention
    Quarantined --> [*]: terminal delivery sweep after retention
    Revoked --> [*]: terminal delivery sweep after retention
    Deleted --> [*]: terminal delivery sweep after retention
```

Only the six states in the table constraint exist, and the SQL `CHECK` couples each state to its legal timestamps, token fields and `terminal_at` ([006_durable_consumers.sql:214-241](../../migrations/006_durable_consumers.sql#L214-L241)). A requeued row re-enters `Pending` with `attempt_count = 0`, `requeue_count` incremented and `requeued_from_terminal = true`; it never reappears as a new event and never stalls `ack_seq` while pending ([consumers.go:1567-1579](../../internal/storage/consumers.go#L1567-L1579)).

### 2.4 Disjoint lock-order domains

```mermaid
flowchart TD
    subgraph DomainA["Domain A: room writes"]
        A1["conversations FOR UPDATE"] --> A2["members"]
        A2 --> A3["invitations and messages"]
        A3 --> A4["outbox"]
        A4 --> A5["durable_events INSERT with event_seq NULL"]
        A5 --> A6["durable_event_targets INSERT"]
        A6 --> A7["retired_provision_keys"]
    end
    subgraph DomainB["Domain B: stream and consumer operations"]
        B1["1 app_event_streams"] --> B2["2 consumer_subscriptions"]
        B2 --> B3["3 consumer_deliveries"]
        B3 --> B4["4 durable_events UPDATE NULL or DELETE prefix"]
        B4 --> B5["5 durable_event_targets CASCADE"]
        B6["SweepTerminalDeliveries: consumer_deliveries DELETE SKIP LOCKED only"]
    end
```

There is deliberately no edge between the two subgraphs: no transaction holds a lock in one domain and waits for a lock in the other. Domain A writes never lock `app_event_streams` because `durable_events` has no foreign key to it ([006_durable_consumers.sql:7-9](../../migrations/006_durable_consumers.sql#L7-L9), [conversations.go:347-355](../../internal/storage/conversations.go#L347-L355)); Domain B only reads Domain A tables through MVCC `SELECT`s (including the live hydration joins and sparse materialization branches). `app_event_streams FOR UPDATE` exclusively serializes all `durable_events` updates and deletes at rank 1, while lease takes `app_event_streams FOR SHARE` then rank 2/3, so a wait-for cycle is structurally impossible ([durable-consumers.md:91-101](../decisions/durable-consumers.md#L91-L101), [protocol.md:325-327](../contracts/protocol.md#L325-L327)).

## 3. Annotated code-reading tour

Read this section with the files open at `cd74a36`. Each stop names the range and the invariant it carries.

### 3.1 `migrations/006_durable_consumers.sql` and `migrations/migrate.go`

- Header comment: no foreign keys from `durable_events` to `conversations`, `messages`, `outbox` or `app_event_streams`; hard deletion stays clean and hot writers never take `FOR KEY SHARE` locks ([006_durable_consumers.sql:1-9](../../migrations/006_durable_consumers.sql#L1-L9)).
- `members.joined_seq` added `NOT NULL DEFAULT 0 CHECK (joined_seq >= 0)`; existing v5 rows remain `0` ([006_durable_consumers.sql:11-13](../../migrations/006_durable_consumers.sql#L11-L13)).
- `app_event_streams` with `last_event_seq`, `trim_seq <= last_event_seq`, `trimmed_at`, finite timestamps, and seed insert for existing apps ([006_durable_consumers.sql:15-30](../../migrations/006_durable_consumers.sql#L15-L30)).
- `durable_events`: identity `insert_order`, unique `event_id`, nullable `event_seq` constrained `> 0`, five-value `event_type`, `conversation_kind`, `seq`, routing fields, `created_at`, and the `durable_events_shape` per-type constraint ([006_durable_consumers.sql:32-79](../../migrations/006_durable_consumers.sql#L32-L79)). Note the `sender`/`principal` grammars and mention bounds.
- Indexes: partial unique `(app, event_seq) WHERE event_seq IS NOT NULL`, unsequenced `(app, insert_order) WHERE event_seq IS NULL`, sparse content stream `(app, conversation, event_seq) WHERE ... IN ('message.created.v1','message.redacted.v1')`, and retention `(app, created_at, event_seq)` ([006_durable_consumers.sql:81-95](../../migrations/006_durable_consumers.sql#L81-L95)).
- `durable_event_targets` with `ON DELETE CASCADE`, primary key `(insert_order, principal)` and the principal lookup index `(app, principal, insert_order)` ([006_durable_consumers.sql:97-108](../../migrations/006_durable_consumers.sql#L97-L108)).
- `consumer_subscriptions` shape, bounds, `consumer_subscriptions_scope_principal`, and the two partial unique indexes: one `(app, principal)` member subscription and one `(app, name)` app-scoped shape reserved for follow-up work ([006_durable_consumers.sql:110-155](../../migrations/006_durable_consumers.sql#L110-L155)).
- `consumer_deliveries`: copied routing envelope columns (no body/metadata), `event_created_at`, state/attempt/token/terminal columns, primary key `(subscription_id, event_seq)`, `UNIQUE (subscription_id, event_id)` and the state-machine `CHECK` ([006_durable_consumers.sql:157-241](../../migrations/006_durable_consumers.sql#L157-L241)).
- Delivery indexes: partial unique active lease per `(subscription_id, conversation)`, FIFO head index for `pending`/`leased`, active-lease reclaim index, quarantine page index, terminal sweep index, and app-level stats index `consumer_deliveries_app_stats` ([006_durable_consumers.sql:243-265](../../migrations/006_durable_consumers.sql#L243-L265)).
- `migrate.go`: compatibility window pinned to 6/6 ([migrate.go:13-16](../../migrations/migrate.go#L13-L16)), embedded SQL ([migrate.go:55-56](../../migrations/migrate.go#L55-L56)), registry entry for version 6 ([migrate.go:65-72](../../migrations/migrate.go#L65-L72)), checksum construction ([migrate.go:74-86](../../migrations/migrate.go#L74-L86)), transactional advisory-locked apply with checksum verification and sequential registry check ([migrate.go:95-184](../../migrations/migrate.go#L95-L184)), and runtime compatibility check requiring a contiguous schema up to a supported version ([migrate.go:186-198](../../migrations/migrate.go#L186-L198)).

The trap in `006` is the absence of foreign keys on `durable_events` and the partial predicates on every index. Adding a foreign key to `app_event_streams` would give every hot writer a `FOR KEY SHARE` lock on the stream row, reintroducing the global contention the two-stage design exists to avoid; dropping the `WHERE event_seq IS NOT NULL` predicate would make the unique index treat all unsequenced rows as duplicates only if NULLs were treated as equal — they are not in a normal unique index — and losing the partial room-stream index would force materialization to scan the whole app stream.

### 3.2 Domain A writers: `conversations.go`, `messages.go`, `members.go`, `invitations.go`

- `Create` seeds members and emits `member.added.v1` for each created member at `seq = 0`; direct-room conflict/lookup branches and keyed-group retirement branches all return before or around the emission loop ([conversations.go:173-251](../../internal/storage/conversations.go#L173-L251)).
- `Join` locks the room, inserts a new member with `joined_seq = lastSeq` using `ON CONFLICT DO NOTHING`, and emits `member.added.v1` only when `RowsAffected() == 1` ([conversations.go:254-291](../../internal/storage/conversations.go#L254-L291)). The comment at [conversations.go:272-273](../../internal/storage/conversations.go#L272-L273) states the fault check: a repeated join keeps the existing row and emits no event.
- `DeleteGroup` locks the room, authorizes manager or service, snapshots `members.principal` **before** deleting rows, deletes outbox/messages/invitations/members and then the conversation, inserts one `conversation.deleted.v1` durable event at the captured `lastSeq`, inserts one target row per captured principal, and retires the provision key ([conversations.go:297-385](../../internal/storage/conversations.go#L297-L385)). Zero `member.removed.v1` storm.
- `Leave` and `RemoveMember` emit `member.removed.v1` only when `deleteMember` actually removed a row; `RemoveMember` on a non-member commits silently, whereas `Leave` by a non-member returns `ErrHidden` (`404 unavailable`) ([conversations.go:407-436](../../internal/storage/conversations.go#L407-L436), [conversations.go:438-473](../../internal/storage/conversations.go#L438-L473)).
- `lockConversation` returns `kind, last_seq` under `FOR UPDATE`; `emitMemberEvent` writes `durable_events` with `event_seq` left NULL and inserts its single target row ([conversations.go:519-534](../../internal/storage/conversations.go#L519-L534), [conversations.go:568-578](../../internal/storage/conversations.go#L568-L578)).
- `Send` locks the room in its own statement, checks membership in a fresh snapshot, compares `send_hash` in constant time before reply/mention validation, inserts the message (body, metadata, mentions, reply) with post-lock `statement_timestamp()`, advances `conversations.last_seq` and sender `read_seq`, allocates a fresh UUID `eventID`, inserts into `outbox ... ON CONFLICT DO NOTHING RETURNING id`, and only when that insert returns a row inserts `durable_events` with the **same returned event ID**; a conflict/no-op returns early without a durable event ([messages.go:123-238](../../internal/storage/messages.go#L123-L238)). `mentions`, `reply_to_seq` and `sender` are copied into `durable_events` as immutable routing headers; `body` and `metadata` are not columns there ([006_durable_consumers.sql:47-62](../../migrations/006_durable_consumers.sql#L47-L62)).
- `RedactMessage` locks the room and checks membership, evaluates the 30-second recall window from `statement_timestamp()` and `created_at`, repeats return the tombstone without a second event, and the first recall clears `body`, `reply_to_seq`, `mentions`, `metadata` and sets `redacted_at`; it then inserts the `message.redacted.v1` outbox row and matching durable event with the same `event_id` only when the outbox insert actually inserted ([messages.go:243-314](../../internal/storage/messages.go#L243-L314)).
- `AddMember` locks the room, checks current role first (so a matching repeat preserves existing state and role mismatch yields `ErrAlreadyMember`), inserts only on `sql.ErrNoRows` with `joined_seq = lastSeq`, emits `member.added.v1` only when a row was inserted, and closes any pending invitations ([members.go:53-104](../../internal/storage/members.go#L53-L104)). `AcceptInvitation` has the same `ON CONFLICT DO NOTHING` insert with `joined_seq = lastSeq` and conditional emission ([invitations.go:241-291](../../internal/storage/invitations.go#L241-L291)).

The subtle transaction-visible point is that `durable_events` is written **after** the room lock and, for messages, only after a successful message + outbox insert. A failed validation or idempotent message replay cannot create an orphan durable event, and the room lock means a later writer in the same room cannot acquire the lock until this transaction commits or rolls back.

### 3.3 `internal/storage/consumers.go`: sequencer, subscriptions and cursor math

- Error values and bounds (`ErrCursorExpired`, `ErrNotQuarantined`, attempt/visibility/lease/batch limits, backoff defaults 500 ms and 30 s) ([consumers.go:20-44](../../internal/storage/consumers.go#L20-L44)).
- `SubscriptionCreate.normalize` applies defaults, validates name/scope `member`/start mode/event type list (sorted, duplicate-free, supported) and attempt/visibility bounds ([consumers.go:208-279](../../internal/storage/consumers.go#L208-L279)). `validAgentCall` requires a non-nil DB, valid app name, valid principal and `actor.Kind == "agent"` ([consumers.go:281-283](../../internal/storage/consumers.go#L281-L283)). `retryBackoff` computes equal-jitter exponential backoff bounded by base and max ([consumers.go:285-318](../../internal/storage/consumers.go#L285-L318)).
- `SequenceDurableEvents` loops up to 5000 rows: checks `EXISTS` for unsequenced rows, opens a fresh transaction, calls `sequenceBatchTx`, commits, and exits early when fewer than the batch limit were assigned ([consumers.go:361-407](../../internal/storage/consumers.go#L361-L407)). `sequenceBatchTx` is the three separate `READ COMMITTED` statements: insert stream row `ON CONFLICT DO NOTHING`, select `last_event_seq, trim_seq ... FOR UPDATE`, assign contiguous numbers and advance `last_event_seq` ([consumers.go:409-436](../../internal/storage/consumers.go#L409-L436)). `lockAndDrainAppStream` is the combined lock+drain helper used by create/reset/sweep ([consumers.go:438-473](../../internal/storage/consumers.go#L438-L473)); `assignUnsequencedTx` uses `ROW_NUMBER() OVER (ORDER BY insert_order ASC)` against `WHERE event_seq IS NULL ORDER BY insert_order LIMIT n` and sets `event_seq = base + rn` ([consumers.go:475-491](../../internal/storage/consumers.go#L475-L491)).
- `CreateSubscription` begins by draining the app stream under the exclusive stream lock, derives `startSeq` as `lastEventSeq` for `head` or `trimSeq` for `join_floor`, inserts the subscription with `created_head_seq = lastEventSeq` and `scan_seq = ack_seq = start_seq`, and on conflict reloads the existing subscription and returns `ErrConflict` unless the normalized config matches ([consumers.go:558-622](../../internal/storage/consumers.go#L558-L622)). `loadSubscription`/`scanSubscription` compute `CursorExpired = scan_seq < trim_seq` and `LagEvents = last_event_seq - scan_seq` ([consumers.go:505-544](../../internal/storage/consumers.go#L505-L544)).
- `lockSubscription` is the mandatory `FOR UPDATE` statement for `Lease`, `Ack`, `Nack`, `Extend`, `Requeue` and `Reset` (`DeleteSubscription` performs an inline `FOR UPDATE`, while `CreateSubscription` locks `app_event_streams`) ([consumers.go:711-727](../../internal/storage/consumers.go#L711-L727)); `advanceAckSeqTx` computes the contiguous watermark in a fresh statement and writes `ack_seq = GREATEST(ack_seq, candidate)` ([consumers.go:729-746](../../internal/storage/consumers.go#L729-L746)).
- `LeaseDeliveries`:
  - validation and `SequenceDurableEvents` before the transaction so hot writers never block behind `FOR SHARE` ([consumers.go:748-774](../../internal/storage/consumers.go#L748-L774));
  - `app_event_streams ... FOR SHARE`, then `lockSubscription`, then `scan_seq < trim_seq -> ErrCursorExpired` without touching `scan_seq` ([consumers.go:776-791](../../internal/storage/consumers.go#L776-L791));
  - sparse materialization CTE: content branch from `members` with `e.event_type IN (...)` and `e.seq > m.joined_seq`; lifecycle branch from `durable_event_targets` with `e.event_seq > GREATEST($4, $6)`; outer union ordered `event_seq ASC LIMIT 500`; insert `consumer_deliveries ... ON CONFLICT (subscription_id, event_seq) DO NOTHING`; if matched count reached 500, `scan_seq = maxMatchedSeq` and `has_more`, otherwise `scan_seq = lastEventSeq` ([consumers.go:806-885](../../internal/storage/consumers.go#L806-L885));
  - expired-lease reclaim in deterministic `event_seq` order with retry backoff or quarantine at `attempt_count >= max_attempts` ([consumers.go:887-952](../../internal/storage/consumers.go#L887-L952));
  - up to 10 reselect rounds: `room_heads` (`DISTINCT ON (conversation) ... ORDER BY conversation, event_seq ASC` excluding already-leased rooms via `NOT EXISTS`, mirrored by the `busy_rooms` CTE in the follow-up `has_more` check), `ready` filtering `state = 'pending' AND next_attempt_at <= statement_timestamp()`, and one MVCC `LEFT JOIN` hydration query over `conversations`, `members` and `messages` ([consumers.go:954-1056](../../internal/storage/consumers.go#L954-L1056));
  - per-type hydration decisions: content rows become `deleted` on missing room/message, `revoked` on non-member or `seq <= joined_seq`, else hydrated message; `member.added.v1` checks room/membership; `member.removed.v1` and `conversation.deleted.v1` carry immutable target capture; each successful row gets `attempt_count + 1`, a fresh UUID `lease_token`, and `leased_until = statement_timestamp() + visibility_ms` ([consumers.go:1023-1103](../../internal/storage/consumers.go#L1023-L1103));
  - terminal updates for revoked/deleted sets and the reselect loop; `has_more` computes whether any non-busy room still has a ready pending head; `advanceAckSeqTx` runs inside the same locked subscription transaction before commit ([consumers.go:1104-1176](../../internal/storage/consumers.go#L1104-L1176)).
- `AckDeliveries` validates UUIDs and duplicate event IDs, locks the subscription, reads matching deliveries ordered by `event_seq`, then applies the token fence: `leased` with matching token transitions to `acked` and records `acked_lease_token`; already-`acked` with matching `acked_lease_token` returns `already_acked`; everything else returns `lease_lost`; `ack_seq` is recomputed before commit ([consumers.go:1178-1293](../../internal/storage/consumers.go#L1178-L1293)).
- `NackDelivery` requires `leased` + matching token (otherwise `ErrLeaseLost`), does not increment `attempt_count` again, transitions to `quarantined` on `action = "quarantine"` or `attempt_count >= max_attempts`, otherwise back to `pending` with explicit or computed backoff, and recomputes `ack_seq` ([consumers.go:1295-1403](../../internal/storage/consumers.go#L1295-L1403)).
- `ExtendDelivery` locks the subscription and pushes `leased_until = GREATEST(leased_until, statement_timestamp() + visibility_ms)` only for `leased` with matching token ([consumers.go:1405-1446](../../internal/storage/consumers.go#L1405-L1446)).
- `ListQuarantine` pages `quarantined` rows in `(terminal_at DESC, event_seq DESC)` with an encoded cursor and subscription/principal anchor ([consumers.go:1448-1533](../../internal/storage/consumers.go#L1448-L1533)); `RequeueDelivery` requires `quarantined`, resets the row to `pending` with `attempt_count = 0`, `requeue_count += 1`, `requeued_from_terminal = true`, `next_attempt_at = statement_timestamp()`, clearing `terminal_at`, `acked_lease_token` and `last_error_code` ([consumers.go:1535-1591](../../internal/storage/consumers.go#L1535-L1591)).
- `ResetSubscription` locks/drains the app stream, locks the subscription, deletes **all** deliveries for that subscription, and rewrites `start_mode`, `start_seq`, `created_head_seq`, `scan_seq` and `ack_seq` to the new start boundary ([consumers.go:1593-1639](../../internal/storage/consumers.go#L1593-L1639)).
- `SweepDurableEvents` drains sequencing under `app_event_streams FOR UPDATE`, computes the contiguous prefix from rows with `created_at >= cutoff`, skips work if `prefix <= trim_seq`, deletes up to `batchSize` rows in `event_seq ASC` order between `trim_seq` and `prefix`, and updates `trim_seq` to the actual maximum deleted sequence only when it advanced ([consumers.go:1641-1711](../../internal/storage/consumers.go#L1641-L1711)).
- `SweepTerminalDeliveries` deletes only `acked`/`quarantined`/`revoked`/`deleted` rows older than cutoff using `FOR UPDATE SKIP LOCKED`, never taking `consumer_subscriptions` or `app_event_streams` locks and never sweeping active rows ([consumers.go:1713-1756](../../internal/storage/consumers.go#L1713-L1756)).
- `ConsumerStats` computes the seven app-wide gauges in a single snapshot query, including `unsequenced_events`, total `lag_events`, oldest pending age, active leases, quarantined count and expired subscriptions ([consumers.go:1758-1798](../../internal/storage/consumers.go#L1758-L1798)).

The trap to notice is the ordering around `lockSubscription`: every mutation takes it in **Statement 1** (or immediately after the app stream lock in `Lease`/`Reset`) and only then reads/mutates deliveries and computes `ack_seq`. Moving `advanceAckSeqTx` into the same statement as the delivery update, or reading deliveries before acquiring the subscription lock, reintroduces the `EvalPlanQual` stale-snapshot window Trap 4 describes.

### 3.4 Delivery lifecycle and validation handlers: `internal/httpapi/consumers.go` and `api.go`

- Fixed operation IDs and names for all 11 subscription routes ([api.go:132-142](../../internal/httpapi/api.go#L132-L142), [api.go:171-181](../../internal/httpapi/api.go#L171-L181)); route table wires every `/v1/subscriptions*` route with `events:consume` + `kindAgentOnly` ([api.go:431-441](../../internal/httpapi/api.go#L431-L441)).
- `authorize` verifies the bearer, checks scope and `kindAgentOnly` **before** path UUID validation and before the operation handler parses the body, returning `403 scope_denied` on either failure ([api.go:520-569](../../internal/httpapi/api.go#L520-L569)). Error mapping adds `409 lease_lost`, `409 not_quarantined`, `410 cursor_expired` and `404 unavailable` for hidden rows ([api.go:663-698](../../internal/httpapi/api.go#L663-L698)).
- Strict request decoding rejects unknown keys (such as `principal`), duplicate keys, nulls and trailing tokens before binding to handler structs ([api.go:819-858](../../internal/httpapi/api.go#L819-L858)); the subscription request structs contain no `principal` field at all and only the documented optional fields ([consumers.go:49-56](../../internal/httpapi/consumers.go#L49-L56), [consumers.go:182-185](../../internal/httpapi/consumers.go#L182-L185), [consumers.go:235-237](../../internal/httpapi/consumers.go#L235-L237), [consumers.go:273-279](../../internal/httpapi/consumers.go#L273-L279), [consumers.go:326-330](../../internal/httpapi/consumers.go#L326-L330), [consumers.go:397-399](../../internal/httpapi/consumers.go#L397-L399)).
- Handler validation: `createSubscription` defaults to `name=default`, `scope_kind=member`, all five event types, `start_mode=head`, rejects `scope_kind != "member"`, validates type membership/duplicates, and bounds `max_attempts` 1..20 and `default_visibility_ms` 1000..300000 ([consumers.go:58-128](../../internal/httpapi/consumers.go#L58-L128)); list/get/delete require no query or empty-body semantics ([consumers.go:130-180](../../internal/httpapi/consumers.go#L130-L180)); lease validates `limit` 1..50 and `visibility_ms` 1000..300000 and increments consumer metrics on success/expiration ([consumers.go:182-233](../../internal/httpapi/consumers.go#L182-L233)); ack validates 1..100 UUID items with no duplicate event IDs ([consumers.go:235-271](../../internal/httpapi/consumers.go#L235-L271)); nack validates action/retry/error code ([consumers.go:273-324](../../internal/httpapi/consumers.go#L273-L324)); extend validates UUIDs and visibility ([consumers.go:326-361](../../internal/httpapi/consumers.go#L326-L361)); quarantine pages with limit/cursor ([consumers.go:363-380](../../internal/httpapi/consumers.go#L363-L380)); requeue requires an empty body and maps success to `204` ([consumers.go:382-395](../../internal/httpapi/consumers.go#L382-L395)); reset requires `{start_mode}` and returns the updated subscription ([consumers.go:397-419](../../internal/httpapi/consumers.go#L397-L419)).
- Metrics: `/metrics` handler serves fixed-cardinality route metrics and calls consumer stats only when `ConsumerStatsFunc` is configured ([api.go:370-410](../../internal/httpapi/api.go#L370-L410)); singleflight stats coalescing uses a 500 ms `consumerStatsTimeout` (with a 550 ms caller wait timer) and logs operation categories without identifiers ([api.go:718-763](../../internal/httpapi/api.go#L718-L763)); `writeConsumerMetrics` emits the 11 operation counters and 7 gauges with no labels, and the client-error help explicitly includes `410` ([api.go:391](../../internal/httpapi/api.go#L391), [api.go:765-796](../../internal/httpapi/api.go#L765-L796)).

### 3.5 Retention worker, CLI and configuration: `internal/outbox/retention.go` and `cmd/messaging/main.go`

- Defaults: 168 h event and delivery retention, 5 minute sweep interval, batch 1000, 30 s sweep timeout ([retention.go:14-22](../../internal/outbox/retention.go#L14-L22)); `RetentionConfig` and validation enforce app format, non-negative TTLs, microsecond precision, batch bounds and minimum 1 s interval when enabled ([retention.go:26-74](../../internal/outbox/retention.go#L26-L74)).
- `SetRetentionConfig` checks the store supports sweeps; `RunRetention` sweeps immediately then on the interval until context cancellation ([retention.go:85-117](../../internal/outbox/retention.go#L85-L117)). `sweepRetention` runs event sweep then delivery sweep with a bounded timeout, increments failure/deletion counters and logs only stage/category ([retention.go:119-185](../../internal/outbox/retention.go#L119-L185)); worker `/metrics` emits the three retention counters ([retention.go:187-195](../../internal/outbox/retention.go#L187-L195)).
- `cmd/messaging/main.go` parses `EVENT_RETENTION_TTL`, `DELIVERY_RETENTION_TTL`, `EVENT_RETENTION_SWEEP_INTERVAL` and `EVENT_RETENTION_BATCH_SIZE` for worker mode ([main.go:221-277](../../cmd/messaging/main.go#L221-L277)), parses `messaging sweep` flags and TTL/batch env for the CLI ([main.go:279-346](../../cmd/messaging/main.go#L279-L346)), wires retention config into the worker ([main.go:612-621](../../cmd/messaging/main.go#L612-L621)) and launches `Run` and `RunRetention` goroutines with bounded drain on shutdown ([main.go:637-678](../../cmd/messaging/main.go#L637-L678)).
- `runSweepBatches` loops both sweeps up to `maxBatches` while a full batch was deleted, and prints one JSON summary `{events_deleted, deliveries_deleted, trim_seq}` ([main.go:841-874](../../cmd/messaging/main.go#L841-L874)); `runSweep` checks schema compatibility before opening sweeps ([main.go:876-888](../../cmd/messaging/main.go#L876-L888)); command dispatch recognizes `worker`, `edge`, `sweep` and `migrate` ([main.go:890-943](../../cmd/messaging/main.go#L890-L943)).

### 3.6 Python SDK and shared tests: `sdk/python/messaging.py`, `pyproject.toml`, `tests/integration.py`

- Error types: `MessagingError(status, code)` plus `CursorExpiredError`, `LeaseLostError`, `NotQuarantinedError` ([messaging.py:72-88](../../sdk/python/messaging.py#L72-L88)); known durable event type set ([messaging.py:91-97](../../sdk/python/messaging.py#L91-L97)); `dedupe_deliveries` splits fresh/duplicate by `event_id` against a caller-owned durable seen-check ([messaging.py:100-120](../../sdk/python/messaging.py#L100-L120)).
- `Client.request` makes no redirects and maps HTTP errors: `410 cursor_expired -> CursorExpiredError`, `409 lease_lost -> LeaseLostError`, `409 not_quarantined -> NotQuarantinedError`, otherwise `MessagingError` ([messaging.py:123-154](../../sdk/python/messaging.py#L123-L154)). The 11 subscription methods are thin validated wrappers; the lease wrapper explicitly documents "never auto-retry an uncertain lease" ([messaging.py:286-374](../../sdk/python/messaging.py#L286-L374), especially [messaging.py:327-330](../../sdk/python/messaging.py#L327-L330)).
- `DurableConsumer` contract and constructor ([messaging.py:470-516](../../sdk/python/messaging.py#L470-L516)): `on_batch` accepts known deliveries and optional dispositions (`ack`, `retry`, `quarantine` with retry/error kwargs); `stop()` sets the stop event; `_ack_with_retry` only retries transient `503`/`OSError` ack failures (at most twice) because ack is idempotent ([messaging.py:518-536](../../sdk/python/messaging.py#L518-L536)); optional background heartbeat calls `extend_delivery` with rotated tokens and drops `LeaseLostError` targets ([messaging.py:538-557](../../sdk/python/messaging.py#L538-L557)); `_nack_known` avoids losing the batch on callback exceptions ([messaging.py:559-567](../../sdk/python/messaging.py#L559-L567)).
- `run_once` calls `lease_deliveries` once (propagating transport/expiry errors), routes unknown event types to `on_unknown_event` and ACKs them without `on_batch`, resolves dispositions, ACKs accepted/unknown items (counting `already_acked`), NACKs others, and returns a summary with `leased`, `acked`, `nacked`, `lease_lost`, `unknown`, `has_more`, `ack_seq` ([messaging.py:569-681](../../sdk/python/messaging.py#L569-L681)). `run_forever` propagates `CursorExpiredError` fail-closed, reports other errors to `on_error` and waits for `stop()`/poll interval ([messaging.py:683-697](../../sdk/python/messaging.py#L683-L697)).
- `sdk/python/pyproject.toml` declares setuptools build metadata, Python `>=3.10`, zero dependencies and `py-modules = ["messaging"]` ([pyproject.toml:1-13](../../sdk/python/pyproject.toml#L1-L13)).
- Integration coverage in `tests/integration.py`: the v5→v6 upgrade verifies retained v5 rows/outbox and rejects mixed schema, then migrates cleanly and delivers a new v6 event with `event_id == outbox.id` ([integration.py:933-1066](../../tests/integration.py#L933-L1066)); `DurableConsumersIntegrationTest` starts at [integration.py:5718](../../tests/integration.py#L5718) and its six scenarios cover agent-only scope/service denial ([integration.py:5849](../../tests/integration.py#L5849)), lifecycle/idempotency/join floor ([integration.py:5924](../../tests/integration.py#L5924)), crash/replay/fencing/FIFO/quarantine ([integration.py:6063](../../tests/integration.py#L6063)), live revocation/rejoin/tombstone/group delete ([integration.py:6342](../../tests/integration.py#L6342)), retention sweep CLI/cursor expiry/reset ([integration.py:6521](../../tests/integration.py#L6521)), and Python runner/label-free metrics ([integration.py:6684](../../tests/integration.py#L6684)). The scripted and real-PostgreSQL scenario tests live in [internal/storage/consumers_test.go:552](../../internal/storage/consumers_test.go#L552), [internal/storage/consumers_test.go:692](../../internal/storage/consumers_test.go#L692), [internal/storage/consumers_test.go:860](../../internal/storage/consumers_test.go#L860), [internal/storage/consumers_test.go:931](../../internal/storage/consumers_test.go#L931), [internal/storage/consumers_test.go:1058](../../internal/storage/consumers_test.go#L1058), and [internal/storage/consumers_test.go:1305](../../internal/storage/consumers_test.go#L1305).

## 4. Hands-on local fault drills

Run these against the disposable Compose lab. The database volume is branch-scoped; do not run destructive SQL against a shared database. Use synthetic tokens only.

### 4.0 Common setup

From the repository root:

```bash
command -v go >/dev/null || export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
make up
export PROJECT="$(make -s project)"
export COMPOSE_PROJECT_NAME="$PROJECT"
dc() { docker compose --env-file .local/dev.env -p "$PROJECT" "$@"; }
export APORT="$(dc port api 8090 | awk -F: '{print $NF}')"
export BASE="http://127.0.0.1:$APORT"
export PYTHONPATH="$PWD/sdk/python"
curl -fsS "$BASE/readyz" && echo
```

The helper scripts use `sdk/python/messaging.py` (`Client`, `DurableConsumer`, `dedupe_deliveries`, error classes). Mint tokens with the dev issuer; flags such as `-ttl` must precede the positional arguments:

```bash
.local/devissuer token -ttl 30m .local/issuer human alice "send history"
.local/devissuer token -ttl 30m .local/issuer agent bot "events:consume send history"
```

### 4.1 Drill 1 — service delegation denial versus agent multi-room intake

Prove that a `service` or `human` token carrying `events:consume` is rejected with `403 scope_denied`, that an agent cannot name another principal, and that one agent subscription receives events from two rooms in a single lease.

```bash
python3 - <<'PY'
import os, subprocess
from messaging import Client, MessagingError

def mint(kind, sub, scopes):
    return subprocess.check_output([
        ".local/devissuer", "token", "-ttl", "30m", ".local/issuer",
        kind, sub, scopes], text=True).strip()

base = os.environ["BASE"]
service_token = mint("service", "adapter", "events:consume provision members:write send history")
human_token = mint("human", "alice", "events:consume send history")
bot_token = mint("agent", "bot", "events:consume send history")
bot = Client(base, lambda: bot_token)
service = Client(base, lambda: service_token)
human = Client(base, lambda: human_token)

for label, client, token in (("service", service, service_token), ("human", human, human_token)):
    try:
        client.create_subscription(token, name=label + "-attempt")
        raise SystemExit(f"{label} unexpectedly created a subscription")
    except MessagingError as error:
        print(f"{label}: ({error.status}, {error.code})")
        assert (error.status, error.code) == (403, "scope_denied")

try:
    bot.request("POST", "/v1/subscriptions", {"principal": "agent:other"}, token=bot_token)
    raise SystemExit("principal override unexpectedly succeeded")
except MessagingError as error:
    print("principal override:", (error.status, error.code))
    assert (error.status, error.code) == (400, "invalid_request")

room1 = service.provision("group", [
    {"kind": "human", "sub": "alice"}, {"kind": "agent", "sub": "bot"}])
room2 = service.provision("group", [
    {"kind": "human", "sub": "alice"}, {"kind": "agent", "sub": "bot"}])
sub = bot.create_subscription(bot_token, name="bot-inbox", start_mode="join_floor")
print("subscription:", sub["principal"], sub["scope_kind"], sub["start_mode"])

human.send(room1, "r1-1", "hello from room one")
human.send(room2, "r2-1", "hello from room two")
lease = bot.lease_deliveries(bot_token, sub["id"], limit=10)
print("leased rooms:", sorted((d["conversation_id"], d["message"]["text"]) for d in lease["deliveries"]))
assert len(lease["deliveries"]) == 2
ack = bot.ack_deliveries(bot_token, sub["id"], [
    {"event_id": d["event_id"], "lease_token": d["lease_token"]} for d in lease["deliveries"]])
print("ack statuses:", [r["status"] for r in ack["results"]], "ack_seq:", ack["ack_seq"])
PY
```

Expected: service and human both print `(403, 'scope_denied')`; the principal override prints `(400, 'invalid_request')`; the lease contains both `room1` and `room2` deliveries because each room has its own FIFO head and room IDs are independent; both ACK with status `acked`. A second agent token attempting `GET /v1/subscriptions/<sub-id>` returns `404 unavailable` because subscription queries are anchored to `(app, principal)` with `scope_kind = 'member'` ([consumers.go:534-543](../../internal/storage/consumers.go#L534-L543)).

The raw HTTP shape is easy to confirm with `curl` as well:

```bash
SERVICE_TOKEN="$(.local/devissuer token -ttl 30m .local/issuer service adapter 'events:consume provision members:write send history')"
curl -sS -w '\nHTTP %{http_code}\n' -X POST "$BASE/v1/subscriptions" \
  -H "Authorization: Bearer $SERVICE_TOKEN" -H 'Content-Type: application/json' -d '{}'
# {"error":"scope_denied"}
# HTTP 403
```

### 4.2 Drill 2 — crash before ack, lease reclaim, stale token and idempotent retry

Simulate a worker that leases one delivery, crashes before ACK, and is replaced by a second worker. Use the database fast-forward used by the integration suite so the drill needs no wall-clock sleep.

```bash
python3 - <<'PY'
import os, subprocess
from messaging import Client, LeaseLostError, dedupe_deliveries

def mint(kind, sub, scopes):
    return subprocess.check_output([
        ".local/devissuer", "token", "-ttl", "30m", ".local/issuer",
        kind, sub, scopes], text=True).strip()

def sql(query):
    command = ["docker", "compose", "--env-file", ".local/dev.env",
               "-p", os.environ["COMPOSE_PROJECT_NAME"],
               "exec", "-T", "db", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
               "-U", "postgres", "-d", "messaging"]
    return subprocess.check_output(command, input=query, text=True).strip()

base = os.environ["BASE"]
service_token = mint("service", "adapter", "provision send history")
worker_token = mint("agent", "worker", "events:consume send history")
human_token = mint("human", "alice", "send history")
service = Client(base, lambda: service_token)
worker = Client(base, lambda: worker_token)
human = Client(base, lambda: human_token)

room = service.provision("group", [
    {"kind": "human", "sub": "alice"}, {"kind": "agent", "sub": "worker"}])
sub = worker.create_subscription(worker_token, name="worker-sub", start_mode="head")
human.send(room, "m1", "work item one")
first = worker.lease_deliveries(worker_token, sub["id"], limit=10, visibility_ms=1000)
d1 = first["deliveries"][0]
print("first lease:", d1["attempt_count"], d1["lease_token"])

sql(f"""UPDATE consumer_deliveries
        SET leased_until = statement_timestamp() - interval '1 second'
        WHERE subscription_id='{sub["id"]}' AND event_id='{d1["event_id"]}';""")
reclaimed = worker.lease_deliveries(worker_token, sub["id"], limit=10)
print("after reclaim before backoff:", reclaimed["deliveries"])
print("row:", sql(f"""SELECT state, attempt_count, last_error_code
                      FROM consumer_deliveries
                      WHERE subscription_id='{sub["id"]}' AND event_id='{d1["event_id"]}';"""))
assert reclaimed["deliveries"] == []

sql(f"""UPDATE consumer_deliveries
        SET next_attempt_at = statement_timestamp() - interval '1 second'
        WHERE subscription_id='{sub["id"]}' AND event_id='{d1["event_id"]}';""")
second = worker.lease_deliveries(worker_token, sub["id"], limit=10)
d2 = second["deliveries"][0]
print("redelivery:", d2["attempt_count"], d2["lease_token"] != d1["lease_token"], d2["message"]["text"])
assert d2["event_id"] == d1["event_id"] and d2["attempt_count"] == 2

stale = worker.ack_deliveries(worker_token, sub["id"],
    [{"event_id": d1["event_id"], "lease_token": d1["lease_token"]}])
print("stale ack:", stale["results"])
assert stale["results"] == [{"event_id": d1["event_id"], "status": "lease_lost"}]
try:
    worker.extend_delivery(worker_token, sub["id"], d1["event_id"], d1["lease_token"])
except LeaseLostError as error:
    print("stale extend:", (error.status, error.code))
    assert (error.status, error.code) == (409, "lease_lost")

processed = {d1["event_id"]}  # stand-in for consumer's durable table retrieved after restart
fresh, duplicate = dedupe_deliveries([d2], lambda event_id: event_id in processed)
print("dedupe:", len(fresh), [d["event_id"] for d in duplicate])
assert fresh == [] and duplicate == [d2]

ack = worker.ack_deliveries(worker_token, sub["id"],
    [{"event_id": d2["event_id"], "lease_token": d2["lease_token"]}])
print("fresh token ack:", ack["results"], "ack_seq:", ack["ack_seq"])
again = worker.ack_deliveries(worker_token, sub["id"],
    [{"event_id": d2["event_id"], "lease_token": d2["lease_token"]}])
print("repeat ack:", again["results"], "ack_seq:", again["ack_seq"])
assert ack["results"][0]["status"] == "acked"
assert again["results"][0]["status"] == "already_acked"
PY
```

Expected: the first lease returns `attempt_count = 1`; the reclaim lease after backdating `leased_until` returns no deliveries and leaves `state = pending, attempt_count = 1, last_error_code = lease_timeout` until backoff elapses; the retry returns a new `lease_token` with `attempt_count = 2`; the stale token yields `lease_lost` (and `409 lease_lost` for extend); `dedupe_deliveries` classifies the redelivery as a duplicate; the new token acks once and then returns `already_acked`.

### 4.3 Drill 3 — live revocation and redacted tombstone hydration

Show two privacy boundaries: a redacted message is hydrated as a five-field tombstone with no body/mentions/metadata, and a member removed after materialization has the pending content delivery revoked while the captured `member.removed.v1` lifecycle event is still delivered.

```bash
python3 - <<'PY'
import json, os, subprocess
from messaging import Client

def mint(kind, sub, scopes):
    return subprocess.check_output([
        ".local/devissuer", "token", "-ttl", "30m", ".local/issuer",
        kind, sub, scopes], text=True).strip()

def sql(query):
    command = ["docker", "compose", "--env-file", ".local/dev.env",
               "-p", os.environ["COMPOSE_PROJECT_NAME"],
               "exec", "-T", "db", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
               "-U", "postgres", "-d", "messaging"]
    return subprocess.check_output(command, input=query, text=True).strip()

base = os.environ["BASE"]
service_token = mint("service", "adapter", "provision members:write send history")
human_token = mint("human", "alice", "send history")
bot_token = mint("agent", "crawler", "events:consume send history")
service = Client(base, lambda: service_token)
human = Client(base, lambda: human_token)
bot = Client(base, lambda: bot_token)

room_c = service.provision("group", [
    {"kind": "human", "sub": "alice"}, {"kind": "agent", "sub": "crawler"}])
room_r = service.provision("group", [
    {"kind": "human", "sub": "alice"}, {"kind": "agent", "sub": "crawler"}])
sub = bot.create_subscription(bot_token, name="privacy-sub", start_mode="join_floor")

anchor = human.send(room_c, "c-anchor", "anchor")
secret = human.send(room_c, "c-secret", "do not keep this", reply_to_seq=1,
                    mentions=[{"kind": "agent", "sub": "crawler"}],
                    metadata={"secret": "meta"})
human.redact_message(room_c, secret["seq"])

first = bot.lease_deliveries(bot_token, sub["id"], limit=10)
anchor_delivery = first["deliveries"][0]
assert anchor_delivery["seq"] == 1 and anchor_delivery["message"]["text"] == "anchor"
bot.ack_deliveries(bot_token, sub["id"],
    [{"event_id": anchor_delivery["event_id"], "lease_token": anchor_delivery["lease_token"]}])

next_lease = bot.lease_deliveries(bot_token, sub["id"], limit=10)
tombstone_delivery = next_lease["deliveries"][0]
print("redacted message payload keys:", sorted(tombstone_delivery["message"]))
print("redacted delivery JSON:", json.dumps(tombstone_delivery))
assert set(tombstone_delivery["message"]) == {
    "id", "seq", "sender", "created_at", "redacted_at"}
blob = json.dumps(tombstone_delivery)
for forbidden in ("do not keep this", "meta", "reply_to_seq", "mentions", "text"):
    assert forbidden not in blob, forbidden
bot.ack_deliveries(bot_token, sub["id"],
    [{"event_id": tombstone_delivery["event_id"], "lease_token": tombstone_delivery["lease_token"]}])
redacted_lease = bot.lease_deliveries(bot_token, sub["id"], limit=10)
redacted_delivery = redacted_lease["deliveries"][0]
assert redacted_delivery["event_type"] == "message.redacted.v1"
print("redacted event delivery keys:", sorted(redacted_delivery["message"]))
bot.ack_deliveries(bot_token, sub["id"],
    [{"event_id": redacted_delivery["event_id"], "lease_token": redacted_delivery["lease_token"]}])

hold = human.send(room_r, "r-hold", "visible before removal")
away_secret = human.send(room_r, "r-secret", "must never leak")
held_lease = bot.lease_deliveries(bot_token, sub["id"], limit=10)
held = held_lease["deliveries"][0]
assert held["seq"] == hold["seq"] == 1
service.remove_member(room_r, kind="agent", sub="crawler")
bot.ack_deliveries(bot_token, sub["id"],
    [{"event_id": held["event_id"], "lease_token": held["lease_token"]}])

removed_lease = bot.lease_deliveries(bot_token, sub["id"], limit=10)
removed = removed_lease["deliveries"][0]
print("after removal:", removed["event_type"], removed["seq"], removed.get("target_principal"))
assert removed["event_type"] == "member.removed.v1"
assert removed["target_principal"] == "agent:crawler"
assert "message" not in removed
assert "must never leak" not in json.dumps(removed_lease)
state = sql(f"""SELECT state FROM consumer_deliveries
                WHERE subscription_id='{sub["id"]}'
                  AND conversation='{room_r}'
                  AND seq={away_secret["seq"]}
                  AND event_type='message.created.v1';""")
print("removed pending message delivery state:", state)
assert state == "revoked"
PY
```

Expected: the redacted message payload has only `id`, `seq`, `sender`, `created_at`, `redacted_at`, and neither the created nor the redacted delivery contains the secret text or metadata/mentions/reply fields; after removing `crawler`, the pending `message.created.v1` delivery for `seq=2` becomes `revoked`, the next lease returns `member.removed.v1` with no `message` field and the captured target `agent:crawler`, and the secret text never appears in the response. Remember the residual boundary from the ADR: a removal committing between `Lease`'s hydration snapshot and the HTTP write can still release one already-authorized event; the very next lease/replay fails closed ([durable-consumers.md:108-112](../decisions/durable-consumers.md#L108-L112)).

### 4.4 Drill 4 — contiguous retention sweep, `410 cursor_expired` and explicit reset

Force events old enough for the sweep, observe that only the contiguous prefix is deleted, fail closed with `410 cursor_expired`, finish an in-flight lease, and then explicitly reset. This drill resets durable rows for app `demo` in the disposable lab so `event_seq` starts at 1 cleanly.

```bash
python3 - <<'PY'
import json, os, subprocess, urllib.request
from messaging import Client, CursorExpiredError

def mint(kind, sub, scopes):
    return subprocess.check_output([
        ".local/devissuer", "token", "-ttl", "30m", ".local/issuer",
        kind, sub, scopes], text=True).strip()

def dc(*args, input=None):
    return subprocess.check_output([
        "docker", "compose", "--env-file", ".local/dev.env",
        "-p", os.environ["COMPOSE_PROJECT_NAME"], *args], input=input, text=True)

def sql(query):
    return dc("exec", "-T", "db", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
              "-U", "postgres", "-d", "messaging", input=query).strip()

def sweep():
    # Equivalent to `messaging sweep`: run the api image with the sweep subcommand.
    out = dc("run", "--rm", "--no-deps", "-T",
             "-e", "APP_ID=demo", "-e", "EVENT_RETENTION_TTL=168h",
             "-e", "DELIVERY_RETENTION_TTL=0", "api", "sweep")
    return json.loads([line for line in out.splitlines() if line.strip()][-1])

base = os.environ["BASE"]
service_token = mint("service", "adapter", "provision send history")
human_token = mint("human", "alice", "send history")
lag_token = mint("agent", "lag", "events:consume send history")
service = Client(base, lambda: service_token)
human = Client(base, lambda: human_token)
lag = Client(base, lambda: lag_token)

room = service.provision("group", [
    {"kind": "human", "sub": "alice"}, {"kind": "agent", "sub": "lag"}])
# Disposable-lab cleanup so the stream starts at event_seq 1.
sql("DELETE FROM consumer_deliveries WHERE app='demo';"
    "DELETE FROM consumer_subscriptions WHERE app='demo';"
    "DELETE FROM app_event_streams WHERE app='demo';"
    "DELETE FROM durable_events WHERE app='demo';")

sub = lag.create_subscription(lag_token, name="lag-sub", start_mode="head")
print("start:", sub["scan_seq"], sub["ack_seq"], sub["last_event_seq"], sub["trim_seq"])
for i in (1, 2):
    human.send(room, f"e{i}", f"event {i}")

inflight_lease = lag.lease_deliveries(lag_token, sub["id"], limit=10)
inflight = inflight_lease["deliveries"][0]
state = lag.get_subscription(lag_token, sub["id"])
print("inflight:", inflight["seq"], "state:",
      state["scan_seq"], state["ack_seq"], state["last_event_seq"],
      state["pending_count"], state["active_leases"])
assert (state["scan_seq"], state["ack_seq"], state["pending_count"]) == (2, 0, 1)

for i in (3, 4):
    human.send(room, f"e{i}", f"event {i}")

# Note: if the lab worker is running, its periodic 5m retention tick can race
# manual backdating; stop the worker first or run this snippet directly.
# Backdate by room seq because e3 and e4 are still unsequenced (event_seq IS NULL)
# until sweep() drains SequenceDurableEvents.
sql(f"UPDATE durable_events SET created_at = statement_timestamp() - interval '8 days'"
    f" WHERE app='demo' AND conversation='{room}' AND seq IN (1, 3, 4);")
s1 = sweep()
print("first sweep:", s1)
assert s1["events_deleted"] == 1 and s1["trim_seq"] == 1

sql(f"UPDATE durable_events SET created_at = statement_timestamp() - interval '8 days'"
    f" WHERE app='demo' AND conversation='{room}' AND seq = 2;")
s2 = sweep()
print("second sweep:", s2)
assert s2["events_deleted"] == 3 and s2["trim_seq"] == 4
print("messages retained:", sql("SELECT count(*) FROM messages WHERE app='demo';"))

state = lag.get_subscription(lag_token, sub["id"])
print("after sweep:", state["cursor_expired"], state["trim_seq"], state["scan_seq"])
assert state["cursor_expired"] is True and (state["trim_seq"], state["scan_seq"]) == (4, 2)
try:
    lag.lease_deliveries(lag_token, sub["id"])
    raise SystemExit("lease unexpectedly succeeded after trim")
except CursorExpiredError as error:
    print("lease after trim:", (error.status, error.code))
    assert (error.status, error.code) == (410, "cursor_expired")

metrics = urllib.request.urlopen(base + "/metrics").read().decode()
values = {}
for line in metrics.splitlines():
    if line and not line.startswith("#"):
        fields = line.split()
        if len(fields) == 2:
            values[fields[0]] = float(fields[1])
for name in ("messaging_consumer_cursor_expired_total",
             "messaging_consumer_expired_subscriptions"):
    print(name, values[name])
assert values["messaging_consumer_cursor_expired_total"] >= 1
assert values["messaging_consumer_expired_subscriptions"] == 1

# In-flight work can still finish before reset.
extended = lag.extend_delivery(lag_token, sub["id"],
    inflight["event_id"], inflight["lease_token"], visibility_ms=120000)
print("extend during gap:", "leased_until" in extended)
acked = lag.ack_deliveries(lag_token, sub["id"],
    [{"event_id": inflight["event_id"], "lease_token": inflight["lease_token"]}])
print("ack during gap:", acked["results"])
assert acked["results"][0]["status"] == "acked"

reset = lag.reset_subscription(lag_token, sub["id"], "head")
print("after reset:", reset["start_mode"], reset["start_seq"], reset["scan_seq"],
      reset["ack_seq"], reset["trim_seq"], reset["last_event_seq"], reset["cursor_expired"])
assert (reset["scan_seq"], reset["ack_seq"], reset["trim_seq"],
        reset["last_event_seq"], reset["cursor_expired"]) == (4, 4, 4, 4, False)
print("deliveries after reset:", sql(f"SELECT count(*) FROM consumer_deliveries WHERE subscription_id='{sub['id']}';"))
e5 = human.send(room, "e5", "event 5")
fresh = lag.lease_deliveries(lag_token, sub["id"], limit=10)
print("post-reset delivery:", e5["seq"], fresh["deliveries"][0]["message"]["text"])
assert fresh["deliveries"][0]["message"]["text"] == "event 5"
PY
```

Expected: the first sweep deletes only `event_seq = 1` (`trim_seq = 1`) even though `seq = 3, 4` are already old, because `seq = 2` is still fresh and only the contiguous prefix may be trimmed. After `seq = 2` is backdated, the second sweep deletes `2, 3, 4` (`trim_seq = 4`) while all four rows remain in `messages`. The subscription reports `cursor_expired = true` with `trim_seq = 4 > scan_seq = 2`; lease raises `CursorExpiredError(410, 'cursor_expired')` and leaves `scan_seq` at `2`; `/metrics` records `messaging_consumer_cursor_expired_total` incremented and `messaging_consumer_expired_subscriptions = 1`; extend and ack on the in-flight lease still work; explicit `reset` returns `scan_seq = ack_seq = trim_seq = last_event_seq = 4`, deletes all deliveries, and a new message `seq = 5` is delivered. Inspect the API metrics directly after the drill (the gauge drops back to `0` after reset while counters remain monotonic):

```bash
curl -fsS "$BASE/metrics" | grep -E '^messaging_consumer_(leases_total|acks_total|cursor_expired_total|subscriptions|expired_subscriptions) '
# worker process metrics expose the periodic sweep counters:
curl -fsS "http://127.0.0.1:$(dc port worker 8091 | awk -F: '{print $NF}')/metrics" \
  | grep -E '^messaging_retention_(events_deleted_total|deliveries_deleted_total|sweep_errors_total) '
```

The worker's `/metrics` exposes `messaging_retention_events_deleted_total`, `messaging_retention_deliveries_deleted_total` and `messaging_retention_sweep_errors_total` for periodic worker sweeps; the on-demand `api sweep` CLI prints the same deletion summary as JSON and does not increment the worker process's counters.

### 4.5 Cleanup

```bash
make down
# make reset   # also removes the branch-scoped volume
```

## 5. Supervisor walkthrough Q&A

Answer each in the order: invariant, mechanism, evidence, disproof.

### Q1. Why can't an agent consume the existing Redis hint stream instead of a separate durable stream?

**Model answer.** Hint v1 is a single-shot, metadata-only Redis Pub/Sub wake-up for online readers, and `outbox` is shaped for that job: `published_at` is global (a publish marks rows published even with zero Redis subscribers), there is no monotonic app-wide ordering key across `(conversation, seq, event_type)`, there are no routing headers for which principals should receive an event, and `DeleteGroup` hard-deletes outbox rows with the room ([conversations.go:350-355](../../internal/storage/conversations.go#L350-L355), [durable-consumers.md:11](../decisions/durable-consumers.md#L11)). A headless agent that crashes mid-inference has no implicit reconnect-and-fetch loop and must receive every matching event after recovering; treating a Redis publish as delivery loses work. Schema v6 adds a separate durable stream with `durable_events`, `durable_event_targets`, `consumer_subscriptions`, `consumer_deliveries` and `app_event_streams`, while message writes insert both outbox and durable rows with the **same UUID `event_id`**, and only when the outbox insert actually inserted ([messages.go:219-235](../../internal/storage/messages.go#L219-L235), [006_durable_consumers.sql:32-108](../../migrations/006_durable_consumers.sql#L32-L108)).

**Disproof.** Disconnect Redis while an agent subscription is active and crash the worker before ACK; a durable event must still be pending/re-leased after Redis returns and the subscription catches up. If losing a hint lost the event even though the subscription had not acked and retention had not trimmed, the separation would be false. If an idempotent `Send` replay emitted a second durable event, the "only on actual outbox insert" rule would be false.

### Q2. How does `event_seq` avoid the `READ COMMITTED` MVCC visibility gap without serializing all rooms on a global counter?

**Model answer.** `event_seq` is not assigned at insert time. Hot writers in Domain A append `durable_events` with `insert_order GENERATED ALWAYS AS IDENTITY` and `event_seq = NULL` inside their existing `conversations FOR UPDATE` transaction, taking no lock on `app_event_streams` because `durable_events` has no FK to it ([006_durable_consumers.sql:7-9](../../migrations/006_durable_consumers.sql#L7-L9), [006_durable_consumers.sql:32-38](../../migrations/006_durable_consumers.sql#L32-L38)). Before materializing or leasing, `SequenceDurableEvents` checks `EXISTS` for `event_seq IS NULL` outside a transaction, then opens a batch transaction and executes three separate statements under `READ COMMITTED`: insert the `app_event_streams` row `ON CONFLICT DO NOTHING` (closing the cold-app race), select `last_event_seq, trim_seq FOR UPDATE`, then a fresh-snapshot `UPDATE` assigning `event_seq = base + ROW_NUMBER() OVER (ORDER BY insert_order ASC)` to up to 500 committed unsequenced rows and advancing `last_event_seq` ([consumers.go:361-491](../../internal/storage/consumers.go#L361-L491)). An uncommitted row from a concurrent transaction is invisible to the sequencer and stays `NULL`; when it commits, a later pass assigns it the next contiguous value. Within a conversation the room lock guarantees an earlier event has committed with a smaller `insert_order` before a later event can acquire the lock, so per-conversation order is exact. Across rooms `event_seq` is commit-visible order, not wall-clock order. The partial unique index `durable_events_app_seq` backs up uniqueness.

**Disproof.** `TestPGScenario1_OutOfOrderCommitSequencerAndColdAppRace` holds a transaction with a smaller `insert_order` uncommitted while another room commits and sequencers run, then commits the first; if `event_seq` values were not strictly `1, 2, 3` contiguous, or the late commit were lost or assigned a gap, the claim would be false ([consumers_test.go:552](../../internal/storage/consumers_test.go#L552)). If concurrent cold-app sequencers created duplicate sequences or errored on the missing stream row, the `INSERT ... ON CONFLICT DO NOTHING` first statement would be insufficient. If a `Send` took a deterministic global counter lock on `app_event_streams`, hot-room throughput would serialize on that row — the design avoids it.

### Q3. How does an agent skip 50,000 unrelated events and avoid replaying pre-join history or ancient lifecycle events?

**Model answer.** Materialization does not scan the app-wide `event_seq` range blindly. It runs an indexed `UNION ALL` with two branches ([consumers.go:806-885](../../internal/storage/consumers.go#L806-L885)): content events drive from the agent's current `members` rows (using the narrow `members_principal_inbox` index) into the partial index `durable_events_room_stream (app, conversation, event_seq) WHERE event_seq IS NOT NULL AND event_type IN ('message.created.v1','message.redacted.v1')`, with `e.event_seq > scan_seq`, `e.seq > m.joined_seq`, and the subscription's `event_types` filter; lifecycle events drive from `durable_event_targets (app, principal, insert_order)` into `durable_events` with `e.event_seq > GREATEST(scan_seq, created_head_seq)`. The union is ordered `event_seq ASC LIMIT 500`. When fewer than 500 rows match, `scan_seq` jumps to `last_event_seq` in one step — skipping any number of noisy-room events in O(matched) — and sets `has_more` only if another ready room head remains after leasing; when 500 match, `scan_seq` advances to the maximum matched sequence and `has_more = (maxMatchedSeq < last_event_seq)` (or another ready room head remains) ([consumers.go:848-876](../../internal/storage/consumers.go#L848-L876)). `joined_seq` is set to the room's `last_seq` at admission, so messages sent before join or while absent between leave and re-add are hidden ([conversations.go:274-275](../../internal/storage/conversations.go#L274-L275), [members.go:83-84](../../internal/storage/members.go#L83-L84), [invitations.go:269-271](../../internal/storage/invitations.go#L269-L271)). Lifecycle targets are filtered by `created_head_seq`, the head captured at subscription creation/reset, so ancient removals/deletions are not replayed out of context ([consumers.go:573-597](../../internal/storage/consumers.go#L573-L597)).

**Disproof.** `TestPGScenario2_SparseRoomNoisyNeighborFIFOAndRequeue` inserts 5,001 durable events into a room the agent is not in and proves new messages in the agent's quiet rooms are leased without starvation ([consumers_test.go:692](../../internal/storage/consumers_test.go#L692)). `TestPGScenario5_RevocationRejoinFloorTombstoneAndDeleteGroup` proves pre-join messages, messages sent while absent, and pre-subscription lifecycle events are excluded ([consumers_test.go:1058](../../internal/storage/consumers_test.go#L1058)). If a quiet room's events were missed while a noisy room had thousands pending, or a pre-join message or pre-subscription removal were delivered, the materialization boundary would be false.

### Q4. Why do FIFO, retry backoff and requeue need `busy_rooms`, `DISTINCT ON` and a partial unique index?

**Model answer.** At most one in-flight lease per `(subscription, conversation)` is enforced by `consumer_deliveries_one_active_lease ... WHERE state = 'leased'` ([006_durable_consumers.sql:243-245](../../migrations/006_durable_consumers.sql#L243-L245)). Inside `LeaseDeliveries`, after reclaiming expired leases (to `pending` with equal-jitter backoff, or to `quarantined` when attempts are exhausted), `room_heads` takes `SELECT DISTINCT ON (conversation) ... ORDER BY conversation, event_seq ASC` over `pending`/`leased` rows excluding any room that has an active lease (`busy_rooms`). Only after picking each room's earliest sequence does `ready` apply `state = 'pending' AND next_attempt_at <= statement_timestamp()`. This means an earlier event in a room waiting through backoff blocks all later events in that room, while other rooms are still leased in the same call; a naive global `ORDER BY event_seq LIMIT n` would let later events overtake a backed-off head ([consumers.go:954-992](../../internal/storage/consumers.go#L954-L992)). A requeued row resets `state = 'pending'`, `attempt_count = 0`, increments `requeue_count`, and sets `requeued_from_terminal = true` ([consumers.go:1567-1578](../../internal/storage/consumers.go#L1567-L1578)); if a newer lease is active in the same room, `busy_rooms` holds the requeued older row pending, and `advanceAckSeqTx` excludes `requeued_from_terminal` rows from the contiguous watermark so the retry can neither stall nor rewind `ack_seq` ([consumers.go:729-746](../../internal/storage/consumers.go#L729-L746)).

**Disproof.** `TestPGScenario2_SparseRoomNoisyNeighborFIFOAndRequeue` verifies FIFO with backoff and requeue behind an active lease ([consumers_test.go:692](../../internal/storage/consumers_test.go#L692)); `test_crash_replay_dedupe_fencing_extend_nack_fifo_and_quarantine` verifies a backed-off head blocks only its own room while another room continues ([integration.py:6063](../../tests/integration.py#L6063)). If a later same-room event were delivered before a pending earlier one, if a requeued historical row jumped ahead of an active newer lease, or if a requeued row caused `ack_seq` to stall/rewind, the FIFO/requeue boundary would be false.

### Q5. Why is `ack_seq` computed only after locking the subscription, and what does `requeued_from_terminal` prevent?

**Model answer.** Under `READ COMMITTED`, an `UPDATE` waiting on concurrent delivery rows can re-evaluate its qual with `EvalPlanQual` against the updated target tuple while its subquery sees an older snapshot; a single-statement `UPDATE ... SET ack_seq = (SELECT MIN(event_seq)-1 ...)` can therefore jump `ack_seq` past an unacked gap. Every transaction that mutates subscription or delivery state therefore locks `consumer_subscriptions(app, id) FOR UPDATE` in its own statement before touching deliveries, serializing all mutations for that subscription, and computes `ack_seq` in a fresh later statement in `advanceAckSeqTx` ([consumers.go:711-746](../../internal/storage/consumers.go#L711-L746)). The candidate is `COALESCE(MIN(event_seq) - 1 over state IN ('pending','leased') AND NOT requeued_from_terminal, scan_seq)`, and the update uses `GREATEST(ack_seq, candidate)`. Every terminal state (`acked`, `quarantined`, `revoked`, `deleted`) advances the watermark; a requeued retry is excluded so its older sequence never stalls or rewinds the primary watermark, and only explicit `reset` can rewind `ack_seq` ([consumers.go:1593-1639](../../internal/storage/consumers.go#L1593-L1639)).

**Disproof.** `TestPGScenario3_EPQSafeConcurrentAcks` races two concurrent acks on different rooms with a barrier and asserts the final `ack_seq == scan_seq` without a jump ([consumers_test.go:860](../../internal/storage/consumers_test.go#L860)); `test_crash_replay_dedupe_fencing_extend_nack_fifo_and_quarantine` checks `ack_seq` around retry/nack and terminal states ([integration.py:6063](../../tests/integration.py#L6063)). If concurrent acks produced an `ack_seq` above an unacked `pending`/`leased` sequence, if a requeued row blocked an otherwise contiguous watermark, or if ack/nack on a gap moved `ack_seq` backward, the invariant would be false.

### Q6. What exactly does Option A copy into `consumer_deliveries`, and how does live hydration avoid leaking recalled content or revoked access?

**Model answer.** `consumer_deliveries` copies only the immutable routing headers (`event_seq`, `event_id`, `event_type`, `conversation`, `conversation_kind`, `seq`, `message_id`, `sender`, `reply_to_seq`, `mentions`, `event_created_at`); it has **no** `body` or `metadata` columns ([006_durable_consumers.sql:157-213](../../migrations/006_durable_consumers.sql#L157-L213)). That decouples the 7-day `durable_events` retention from already-materialized deliveries without duplicating user content. Every `LeaseDeliveries` hydration joins live `conversations`, `members` and `messages` in one MVCC snapshot: missing conversation or message becomes terminal `deleted`; a content delivery whose agent is no longer a member or whose `seq <= joined_seq` becomes terminal `revoked`; only a still-authorized row becomes `leased` and returns a live message. If `messages.redacted_at IS NOT NULL`, `messageRow.message()` returns only `{id, seq, sender, created_at, redacted_at}` — the routing `reply_to_seq`, `mentions`, `metadata` and `text` are never emitted for a tombstone ([consumers.go:1023-1048](../../internal/storage/consumers.go#L1023-L1048), [messages.go:98-115](../../internal/storage/messages.go#L98-L115)). `member.removed.v1` and `conversation.deleted.v1` need no current membership because authorization is the immutable target captured at materialization; `DeleteGroup` snapshots members before deleting and emits one deletion event targeting them ([conversations.go:324-378](../../internal/storage/conversations.go#L324-L378)).

**Disproof.** `test_live_revocation_rejoin_redaction_tombstone_and_group_delete` asserts the tombstone key set, absence of secret text/metadata/mentions/reply, `revoked` state for removed membership, and rejoin floor behavior ([integration.py:6342](../../tests/integration.py#L6342)); `TestPGScenario5` covers the same in-process ([consumers_test.go:1058](../../internal/storage/consumers_test.go#L1058)). A residual is documented honestly: a membership removal committing between the hydration snapshot and the HTTP response write can release one already-authorized event; the next lease/replay fails closed. If a redacted body or metadata appeared in a delivery, or a removed member received content after removal at the next lease, Option A would be false. Copying bodies into `consumer_deliveries` would also fail the retention-independence claim when `durable_events` is swept.

### Q7. How does retention avoid creating sequence holes, and why is `410 cursor_expired` fail-closed instead of silently resetting?

**Model answer.** `SweepDurableEvents` locks `app_event_streams FOR UPDATE`, drains sequencing, and computes the contiguous expired prefix from the earliest still-fresh row: `COALESCE((SELECT MIN(event_seq) - 1 FROM durable_events WHERE app=$1 AND event_seq IS NOT NULL AND created_at >= cutoff), last_event_seq)`. It only deletes rows with `trim_seq < event_seq <= prefix` in `event_seq ASC` order up to the batch size and advances `trim_seq` to the actual maximum deleted sequence in the same transaction; if the oldest unexpired event is `seq = 2`, an older-timestamp row at `seq = 4` cannot be deleted yet ([consumers.go:1641-1711](../../internal/storage/consumers.go#L1641-L1711)). `LeaseDeliveries` takes `app_event_streams FOR SHARE` so the sweep cannot trim underneath a scan; if `scan_seq < trim_seq`, it returns `ErrCursorExpired` mapped to `410 {"error":"cursor_expired"}` without modifying `scan_seq` ([consumers.go:776-791](../../internal/storage/consumers.go#L776-L791), [api.go:681-689](../../internal/httpapi/api.go#L681-L689)). The client must resync canonical history via `GET /v1/conversations/{id}/messages`, then explicitly call `reset`; ack/nack/extend stay allowed during the gap so in-flight leases can drain. `Reset` deletes all deliveries (invalidating lease tokens) and sets `scan_seq`/`ack_seq`/`created_head_seq` to the new start boundary ([consumers.go:1593-1639](../../internal/storage/consumers.go#L1593-L1639)). `messages` stays unbounded and terminal deliveries are swept separately only after `DELIVERY_RETENTION_TTL` — active `pending`/`leased` rows are never age-swept ([consumers.go:1713-1756](../../internal/storage/consumers.go#L1713-L1756)).

**Disproof.** `test_retention_sweep_cli_cursor_expired_and_reset` backdates `event_seq` 1, 3, 4 while 2 is fresh, proves only `seq = 1` is deleted, then drives `410 cursor_expired`, in-flight extend/ack, explicit reset, and post-reset delivery, and separately proves terminal sweep deletes only terminal rows ([integration.py:6521](../../tests/integration.py#L6521)); `TestPGScenario4` mirrors it in-process ([consumers_test.go:931](../../internal/storage/consumers_test.go#L931)). If retention produced an `event_seq` hole, if `lease` succeeded or moved `scan_seq` after trim passed it, or if `DurableConsumer` auto-reset and skipped history on `410`, the fail-closed boundary would be false.

### Q8. What stops a service or human token from consuming agent events, and how does the Python SDK avoid unsafe retries and duplicate side effects?

**Model answer.** Every `/v1/subscriptions*` route is registered with both scope `events:consume` and `kindAgentOnly`; `authorize` verifies the JWT, checks scope **and** `Kind == "agent"` before path UUID validation or JSON body parsing, and returns stateless `403 scope_denied` when either fails ([api.go:431-441](../../internal/httpapi/api.go#L431-L441), [api.go:544-569](../../internal/httpapi/api.go#L544-L569)). A `service` or `human` token carrying `events:consume` still gets `403`; an agent cannot pass a `principal` field because strict JSON decoding rejects unknown keys and the request structs have no such field ([api.go:819-858](../../internal/httpapi/api.go#L819-L858), [consumers.go:49-56](../../internal/httpapi/consumers.go#L49-L56)); `scope_kind` must be `member` in F8 ([consumers.go:75-80](../../internal/httpapi/consumers.go#L75-L80)); principal is derived from the token as `agent:<sub>`, one subscription per `(app, principal)` is enforced by partial unique index, cross-principal IDs return `404 unavailable`, and identical create replays return `200` without resetting cursors while changed config returns `409 key_conflict` ([006_durable_consumers.sql:143-155](../../migrations/006_durable_consumers.sql#L143-L155), [consumers.go:558-622](../../internal/storage/consumers.go#L558-L622)). The SDK is zero-dependency and synchronous ([pyproject.toml:1-13](../../sdk/python/pyproject.toml#L1-L13)); `DurableConsumer` calls `token_provider()` for each outbound lease/extend/ack/nack (so short-lived tokens can rotate mid-batch), never auto-retries an uncertain `lease` response (a timeout may already have materialized and leased work under a fresh token), retries only idempotent ACK transient failures, exposes `CursorExpiredError` fail-closed with no silent reset, and provides `dedupe_deliveries()` so the caller persists `(subscription_id, event_id)` in the same transaction as its side effects and still ACKs duplicates ([messaging.py:100-120](../../sdk/python/messaging.py#L100-L120), [messaging.py:327-330](../../sdk/python/messaging.py#L327-L330), [messaging.py:470-697](../../sdk/python/messaging.py#L470-L697)).

**Disproof.** `test_agent_only_scope_and_service_delegation_denial` exercises all 11 routes with `service`, `human` and an un-scoped agent, rejects `principal` and `scope_kind: app`, verifies cross-principal `404 unavailable` and multi-room agent intake ([integration.py:5849](../../tests/integration.py#L5849)); `test_python_durable_consumer_runner_and_label_free_metrics` exercises heartbeat extend ordering, duplicate classification via `dedupe_deliveries`, `CursorExpiredError` propagation without auto-reset, and label-free metrics ([integration.py:6684](../../tests/integration.py#L6684)). If a service token with `events:consume` created a subscription, if a duplicate ACK after crash re-ran side effects instead of returning `already_acked`, or if an uncertain lease were automatically retried for a second token, the boundary would be false.

## 6. What this chapter does not claim

This is teaching material pinned to the F8 implementation at `cd74a36`. Local verification evidence is recorded in [F8 evidence](../engineering/evidence/F8.md) at revision `cd74a36`; this chapter does not restate timings/counts, and does not claim owner acceptance, teach-back, remote push, publication or benchmark performance.

- **Owner acceptance, teach-back, or push.** Local verification at `cd74a36` supports only the bounded correctness claims in the F8 evidence and ADR; none of those is owner acceptance, teach-back, or a remote push.
- **App-scoped `service` intake, Core push notifications, or CAMS minting.** F8 delivers member-scoped `agent` durable consumption only. `scope_kind = 'app'`, the app-scoped partial unique index and `consumer_subscriptions` table are forward-compatible shapes ready for F8b/F9; `CAMS`, `campusly-ai-engine`, `cams-h5` and Core push workers are not part of this checkout's F8 scope ([durable-consumers.md:7](../decisions/durable-consumers.md#L7), [protocol.md:277-281](../contracts/protocol.md#L277-L281)).
- **Backfill of pre-v6 history.** Upgrading v5 → v6 preserves existing `messages` and sets existing `members.joined_seq = 0`, while `durable_events` starts cleanly from v6 writes onward. Historical v5 messages are readable through history but never appear as durable events ([006_durable_consumers.sql:11-13](../../migrations/006_durable_consumers.sql#L11-L13), [integration.py:933-1066](../../tests/integration.py#L933-L1066)).
- **Exactly-once side effects.** The engine provides at-least-once leasing with token fencing and an idempotent ack/dedupe contract; consumers must persist `(subscription_id, event_id)` deduplication state alongside their own writes and across backup restores. A restore of an older backup rewinds `last_event_seq`/`trim_seq`/`ack_seq` and can replay already-processed `event_id`s ([durable-consumers.md:114](../decisions/durable-consumers.md#L114)).
- **A sub-millisecond revocation guarantee.** As with the WebSocket edge, a membership removal committing between hydration and the HTTP response write can release one already-authorized event; the next lease or replay fails closed ([durable-consumers.md:109](../decisions/durable-consumers.md#L109)).
- **Unbounded single-agent throughput or multi-replica benchmarks.** `Lease`/`Ack`/`Nack`/`Extend`/`Requeue` serialize on one subscription row; different agents run in parallel. No throughput result is claimed here.
- **Indefinite quarantine retention.** Quarantined deliveries expire under `DELIVERY_RETENTION_TTL` (default 7 days from `terminal_at`); operators wanting longer dead-letter inspection must configure a larger TTL ([durable-consumers.md:112](../decisions/durable-consumers.md#L112)).
- **Deleting `outbox` or changing Hint v1.** `outbox`, the seven-field Redis hint, and the H5 live edge remain the live-user path; F8 adds tables and one column without modifying migrations `001`–`005` ([migrate.go:65-72](../../migrations/migrate.go#L65-L72)).

## 7. Evidence and references

The implementation revision for this chapter is `cd74a36` (`cd74a3656c672a5a7804318d7d84eb5a175f2a83`) on branch `f8/durable-event-consumption`. Verification evidence is recorded in [F8 evidence](../engineering/evidence/F8.md) at that revision. The frozen design is [durable-consumers.md](../decisions/durable-consumers.md); the wire contract is [protocol.md:273-335](../contracts/protocol.md#L273-L335); migration 006 is [006_durable_consumers.sql](../../migrations/006_durable_consumers.sql); the registry and compatibility window are [migrate.go](../../migrations/migrate.go).

At `cd74a36`, status vocabulary follows the [engineering constitution](../engineering/constitution.md#L23): **IMPLEMENTED** source exists, **TESTED** names checks that ran with their outcomes in [F8 evidence](../engineering/evidence/F8.md), **VERIFIED** requires evidence for the bounded claims, and owner acceptance/teach-back/remote push remain separate.
