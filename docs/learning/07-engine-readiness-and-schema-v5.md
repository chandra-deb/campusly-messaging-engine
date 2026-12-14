# Chapter 7 — The Clock, The Tombstone, And The Browser That Could Not Read The Error

> **Field guide, Chapter 7.** Prerequisite: [Chapter 1, group lifecycle and revocation](01-group-lifecycle-and-revocation.md), [Chapter 3, the outbox and Redis-hint chapter](03-outbox-worker-and-redis-hints.md), [Chapter 4, the live edge](04-live-transport-and-websocket-edge.md), and [Chapter 6, one clock many machines](06-one-clock-many-machines.md). This chapter reads the F7.1 implementation at verified checkout `56e13dc` (`56e13dc4d060d008f47ea0196c1451fc7643d1d0`) on branch `f7.1/engine-readiness`. Every Go, SQL and Python SDK source `file:line` citation matches `56e13dc`.
>
> **Status, stated honestly.** F7.1 is **VERIFIED locally** at `56e13dc` and **owner-accepted on 15 December 2026** against the bounded claims in [F7.1 evidence](../engineering/evidence/F7.1.md), with raw excerpts in [check-56e13dc.txt](../engineering/evidence/check-56e13dc.txt) and [integration-56e13dc.txt](../engineering/evidence/integration-56e13dc.txt) and the exit record in [F7.1 handoff](../handoff/F7.1.md): `make check` and `make verify` (`94/94` real-PostgreSQL, real-Redis and real-edge integration tests in `381.611s`, 4 smoke checks, 107/107 SDK tests, 242+10 Go tests under `-race`, 178/178 F3.1/F3.2 analysis and telemetry tests) exited `0`. Local verification does **not** claim teach-back, a benchmark or throughput result, or remote publication, and no merge or tag SHA beyond `56e13dc`/`133b409` is claimed inside this chapter. The frozen contract is [schema-v5.md:1-84](../decisions/schema-v5.md#L1-L84) and [protocol.md:197-278](../contracts/protocol.md#L197-L278).
>
> **Companion documents.** [Schema v5 decision](../decisions/schema-v5.md), [messaging v1/v5 contract](../contracts/protocol.md), [F3.2 measurement chapter](06-one-clock-many-machines.md), [live edge chapter](04-live-transport-and-websocket-edge.md), [living technical report](../reports/standalone-messaging.md), [roadmap](../engineering/roadmap.md).

## 1. The story: six ways a clean launch could have gone wrong

F0–F6 verified a generic engine on Schema v4. F7.1 is the first milestone with an external deadline: Campusly is about to ship an H5 client, and five capabilities have to land together because they all touch the same `conversations` row, the same sequence space, and the same lock hierarchy. The owner chose a clean pre-launch contract with no compatibility shims and froze it in one append-only migration, [schema-v5.md:5-7](../decisions/schema-v5.md#L5-L7). The following six scenes are the failure modes that contract was written to prevent. Each is a real trap in the code, not a hypothetical.

**`09:00:00` — The migration clock bomb.** F0–F4 stored no `created_at` on `messages`; the time lived on `outbox.created_at`, written in the same transaction. The tempting one-line upgrade is `ALTER TABLE messages ADD COLUMN created_at timestamptz NOT NULL DEFAULT now()`. Every row in the table would receive the migration's wall-clock instant. A recall rule of "within 30 seconds of `created_at`" would then make *every ancient message* recallable for thirty seconds after the upgrade, and inbox ordering by `last_activity_at` would scramble. The migration instead adds the column nullable, backfills it from the correlated `(app, conversation, seq, 'message.created.v1')` outbox row, falls back to `conversations.created_at`, then `statement_timestamp()`, and only then applies `SET NOT NULL` ([005_engine_readiness.sql:29-50](../../migrations/005_engine_readiness.sql#L29-L50), [005_engine_readiness.sql:71-74](../../migrations/005_engine_readiness.sql#L71-L74)).

**`09:00:01` — The ghost plaintext.** A sender posts "ok" with `client_key=k1`, recalls it, and retries the exact same send. The plaintext is gone from the row, so a naive lookup cannot recognize the retry: it would allocate a new sequence, or return `409` because a field no longer matches. Worse, if equality were checked by comparing the body text, an attacker with database read access could store a short hash of a short recalled word and invert it by guessing. F7.1 stores a binary length-prefixed SHA-256 digest salted with the message's own UUID, computed identically in Go and in PostgreSQL's built-in `sha256()`, and compares it in constant time before it validates `reply_to_seq` or `mentions` ([send_hash.go:14-27](../../internal/storage/send_hash.go#L14-L27), [messages.go:146-164](../../internal/storage/messages.go#L146-L164), [005_engine_readiness.sql:51-65](../../migrations/005_engine_readiness.sql#L51-L65)).

**`09:00:02` — The escape drift.** Go's `json.Marshal` escapes `<`, `>`, and `&` as `\u003c`, `\u003e`, `\u0026`, whereas PostgreSQL's JSON builders do not. If `send_hash` hashed a JSON array of the send fields (the way `provision_hash` did), PostgreSQL's migration `005` backfill of legacy v4 `body` rows containing `<`, `>`, or `&` would disagree with Go's retry digest and turn valid post-upgrade retries into `409 key_conflict`. F7.1 therefore uses binary length-prefixed framing for `send_hash` (so Go and SQL built-in `sha256()` match bit-for-bit on v4 `body` rows) and a dedicated canonical metadata encoder that sorts keys bytewise and escapes only quotes, backslashes, and C0 controls — no HTML escaping — so metadata retries stay identical across key order, whitespace, `jsonb` round-trips, and `\u003c`-escaped inputs ([metadata.go:234-262](../../internal/storage/metadata.go#L234-L262), [send_hash.go:37-54](../../internal/storage/send_hash.go#L37-L54)).

**`09:00:03` — The negative unread count.** F3.2 proved that the `conversations` row is the hot lock in a busy room. Read receipts must therefore not touch it. The tempting design puts `read_seq` on the member row and also updates `conversations.last_activity_at` or takes `FOR UPDATE` for consistency; that queues every `MarkRead` behind every `Send`. F7.1 keeps `MarkRead` to a single `UPDATE members ... FROM conversations` under `FOR NO KEY UPDATE` on `members` only, and leaves both `members.read_seq` and `conversations.last_activity_at` unindexed so the updates stay HOT ([messages.go:377-392](../../internal/storage/messages.go#L377-L392), [005_engine_readiness.sql:1-4](../../migrations/005_engine_readiness.sql#L1-L4)). There is a second, subtler bug: under `READ COMMITTED`, a concurrent same-user `Send` can commit `read_seq=11, last_seq=11` while `MarkRead` waits on the members row. `EvalPlanQual` re-reads the new member tuple but joins against the *old* `conversations` snapshot with `last_seq=10`; `unread_count = 10 - 11 = -1`. The `RETURNING GREATEST(c.last_seq, m.read_seq)` clamp closes it ([messages.go:362-375](../../internal/storage/messages.go#L362-L375), [messages.go:390-392](../../internal/storage/messages.go#L390-L392)).

**`09:00:04` — The zombie group.** A keyed group is hard-deleted. A late retry of the original `POST /conversations` with the same `client_key` arrives. A `deleted_at` soft-delete flag would leave a row occupying the unique `(app, provision_creator, client_key)` index, so the retry either resurrects a zombie room or fails with an ambiguous conflict. F7.1 deletes every child row and the conversation itself in one transaction, and records the key in `retired_provision_keys` so a replay is `404 unavailable` (same hash) or `409 key_conflict` (different hash) forever ([conversations.go:275-328](../../internal/storage/conversations.go#L275-L328), [conversations.go:330-347](../../internal/storage/conversations.go#L330-L347), [005_engine_readiness.sql:130-141](../../migrations/005_engine_readiness.sql#L130-L141)). The self-referential reply foreign key is a second trap: `ON DELETE RESTRICT` checks per row *inside* the statement and breaks a single-statement room-wide message delete, so the migration pins `ON DELETE NO ACTION` with a partial index for the referencing-side check ([005_engine_readiness.sql:102-110](../../migrations/005_engine_readiness.sql#L102-L110)).

**`09:00:05` — The silent recall in a pub/sub world.** A recall publishes `message.redacted.v1`, the first *mutable* event in the system. Redis Pub/Sub is at-most-once: if the hint is lost while the client is offline, the client keeps showing the old text forever because a redaction creates no `seq` gap to trigger catch-up. And a normal `message.created.v1` hint at or below the cursor is deliberately ignored, so treating the redaction hint the same way would drop the one event that matters. The SDK therefore accepts a redaction hint *at any* `seq`, refetches `after=seq-1&limit=1`, replaces the cached message in place without rewinding `cursor`, emits `on_redaction`, and — on reconnect, `4409`, or `4503` — refetches every cached unredacted message within a 35-second window anchored at socket drop ([messaging.py:1012-1035](../../sdk/python/messaging.py#L1012-L1035), [messaging.py:1251-1280](../../sdk/python/messaging.py#L1251-L1280), [messaging.py:1282-1328](../../sdk/python/messaging.py#L1282-L1328)).

**`09:00:06` — The invisible browser error.** The H5 client sends a perfectly valid `send`, gets a `409 key_conflict`, and cannot read the code: the browser applied the same-origin policy to an error response that lacked `Access-Control-Allow-Origin`. An allowlist that only checks the happy path, or that adds headers only in middleware after auth, fails closed on exactly the errors a client needs. It is worse on operations routes: a present `Origin` on `/metrics` must be rejected without leaking the metrics body. F7.1 factors one canonical-origin parser shared by `CORS_ALLOWED_ORIGINS` and `WS_ALLOWED_ORIGINS`, runs preflight before auth and `ServeMux`'s `405` wrapper, fails closed on ops paths, and emits `Access-Control-Allow-Origin` plus `Vary: Origin` on every allowed-origin response including `4xx` and `5xx` ([origin.go:1-2](../../internal/origin/origin.go#L1-L2), [cors.go:53-105](../../internal/httpapi/cors.go#L53-L105), [api.go:353-402](../../internal/httpapi/api.go#L353-L402)).

These six scenes are the chapter. The design is frozen in [schema-v5.md:9-15](../decisions/schema-v5.md#L9-L15), [schema-v5.md:36-58](../decisions/schema-v5.md#L36-L58), [schema-v5.md:60-74](../decisions/schema-v5.md#L60-L74), and the wire contract in [protocol.md:197-266](../contracts/protocol.md#L197-L266).

The chapter has seven acts:

| Act | Question | Boundary |
| --- | --- | --- |
| I | How do historical rows get a creation time without reopening the recall window? | Nullable add, correlated backfill, `SET NOT NULL`, post-lock `statement_timestamp()` |
| II | How does a retry survive redaction without leaking short plaintext? | Salted binary length-prefixed `send_hash`, Go/SQL parity, constant-time compare before validation |
| III | How do read receipts stay off the hot room row? | `FOR NO KEY UPDATE` on `members` only, `GREATEST` clamp, unindexed HOT columns |
| IV | How does a deleted group stay deleted? | Hard delete + `retired_provision_keys`, `NO ACTION` self-FK, partial and full indexes |
| V | How does a client learn about a recall it never saw? | `message.redacted.v1`, in-place update, 35-second reconnect heal |
| VI | How does a browser read a structured error? | Exact-origin shared parser, preflight before auth, ACAO on `4xx`/`5xx`, ops fail closed |
| VII | What is actually verified, and what remains a gate? | `VERIFIED` locally at `56e13dc` (`make check` + `make verify` `94/94`) and owner-accepted; teach-back and remote push remain separate and pending |

The naive design and its cost:

| Naive choice | What fails | F7.1 boundary |
| --- | --- | --- |
| `ADD COLUMN created_at NOT NULL DEFAULT now()` | Every v4 message recallable for 30s; inbox order scrambled | Nullable add, backfill from outbox, then `SET NOT NULL` |
| Compare `body` text, or an unsalted short hash | Retry after recall loses idempotency; short words guessable | Salted `send_hash` over binary-framed fields, compared in constant time |
| Hash a JSON array with `json.Marshal` | `<`, `>`, `&` in v4 `body` escape in Go but not SQL backfill; uncanonicalized metadata breaks key-order/escape retries | Binary length-prefixed `send_hash` framing + canonical metadata encoder with no HTML escaping |
| `MarkRead` takes `conversations FOR UPDATE` | Every receipt queues behind every send in the hot room | Single `UPDATE members ... FROM conversations`, no room row lock |
| Return `c.last_seq` raw from `MarkRead` | `EvalPlanQual` yields `unread_count = -1` | `GREATEST(c.last_seq, m.read_seq)` in `RETURNING` and in `newReadState` |
| `deleted_at` soft delete | Key stays in the unique index; zombie or ambiguous conflict | Hard delete plus retired key row |
| `ON DELETE RESTRICT` self-FK | One-statement room-wide message delete fails row by row | `NO ACTION` with a partial referencing-side index |
| Ignore redaction hints at or below cursor | Offline recall is never healed; no `seq` gap to trigger catch-up | Redaction hint applies in place; 35-second reconnect heal |
| Add CORS headers after auth in a route | Browser cannot read `409 key_conflict`; ops leak on `Origin` | `wrapCORS` outside auth/`ServeMux`, exact parser, ACAO on all statuses |

## 2. Act I — The migration clock bomb

### 2.1 The timestamp did not live where the recall looked

The recall rule is `statement_timestamp() <= created_at + interval '30 seconds'` under `conversations ... FOR UPDATE` ([messages.go:249-252](../../internal/storage/messages.go#L249-L252)). Schema v4 had no `messages.created_at`, but every `message.created.v1` outbox row carries the exact insert-time timestamp in the same transaction as the message. The migration exploits that coincidence:

1. Drop `messages_body_check`, relax `body NOT NULL`, add `created_at`, `redacted_at`, `reply_to_seq`, `metadata`, and `send_hash` as nullable columns, and add `mentions` as `text[] COLLATE "C" NOT NULL DEFAULT '{}'::text[]` ([005_engine_readiness.sql:29-37](../../migrations/005_engine_readiness.sql#L29-L37)).
2. Backfill `created_at` from the correlated outbox lookup, falling back to `conversations.created_at`, then `statement_timestamp()` ([005_engine_readiness.sql:43-50](../../migrations/005_engine_readiness.sql#L43-L50)).
3. Only then apply `SET NOT NULL`, `DEFAULT now()`, and the named checks ([005_engine_readiness.sql:71-101](../../migrations/005_engine_readiness.sql#L71-L101)).
4. Backfill `conversations.last_activity_at` from `GREATEST(c.created_at, MAX(m.created_at))` and constrain it finite and not before `created_at` ([005_engine_readiness.sql:112-120](../../migrations/005_engine_readiness.sql#L112-L120)).

The same shape applies to read state: `members.read_seq` is added with `DEFAULT 0`, backfilled to `c.last_seq` so existing members do not wake up with an unread explosion, and `joined_at` backfills to `c.created_at` ([005_engine_readiness.sql:9-22](../../migrations/005_engine_readiness.sql#L9-L22)). New members admitted by `Join` or invitation acceptance initialize `read_seq = last_seq` under `conversations ... FOR UPDATE` with `ON CONFLICT DO NOTHING` ([conversations.go:262-264](../../internal/storage/conversations.go#L262-L264), [invitations.go:269-271](../../internal/storage/invitations.go#L269-L271)); `AddMember` checks `memberRole` under the room lock first, skips `INSERT` on an idempotent match (preserving `read_seq` and `joined_at`), returns `ErrAlreadyMember` on an explicit role mismatch, and executes a plain `INSERT` with `read_seq = last_seq` only when `memberRole` returns `sql.ErrNoRows` ([members.go:72-86](../../internal/storage/members.go#L72-L86)).

`migrations/migrate.go` registers `005_engine_readiness` with a SHA-256 checksum and pins `MinSupportedVersion = MaxSupportedVersion = 5` ([migrate.go:14-15](../../migrations/migrate.go#L14-L15), [migrate.go:52-67](../../migrations/migrate.go#L52-L67), [migrate.go:79-82](../../migrations/migrate.go#L79-L82)). A failed migration rolls back under the advisory lock; there are no destructive down migrations ([schema-v5.md:84](../decisions/schema-v5.md#L84)).

### 2.2 `statement_timestamp()` after the lock, not `now()`

`now()` is frozen at transaction start. If a `Send` waits ten seconds on `conversations ... FOR UPDATE`, stamping with `now()` would shorten the recall window by ten seconds. The insert therefore uses `statement_timestamp()` in `INSERT ... RETURNING created_at`, and that exact returned timestamp feeds both the `conversations.last_seq / last_activity_at` update and the outbox row ([messages.go:204-219](../../internal/storage/messages.go#L204-L219)). `GREATEST(last_activity_at, $4)` prevents a clock jitter from stepping activity backward. The SDK's 35-second heal window, likewise, is measured from server timestamps only; a local `now` is accepted but deliberately not consulted ([messaging.py:812-815](../../sdk/python/messaging.py#L812-L815)).

**Invariant F1.** Historical `created_at` is never the migration clock: it is the matching `outbox.created_at`, else `conversations.created_at`, else `statement_timestamp()`. New writes stamp post-lock `statement_timestamp()` once and reuse that value for message, inbox activity, and outbox. Schema is append-only at v5 with a checksum and a single-version compatibility window.

## 3. Act II — The ghost plaintext and the escape drift

### 3.1 The replay namespace survives the body's death

The idempotency key is `(app, conversation, typed sender, client_key)`. `Send` looks up that row *after* acquiring `conversations ... FOR UPDATE` and re-checking membership in a fresh statement ([messages.go:135-149](../../internal/storage/messages.go#L135-L149)). When the row exists it may be a tombstone, so the code compares digests, not content: it recomputes `ComputeSendHash(existing.ID, incoming payload)` and uses `subtle.ConstantTimeCompare` before it ever inspects `reply_to_seq` or `mentions` ([messages.go:150-164](../../internal/storage/messages.go#L150-L164)). An identical retry after self-recall or peer departure returns `200` with the canonical message or tombstone; a changed payload returns `ErrConflict`, mapped to `409 key_conflict` without retaining the recalled plaintext ([api.go:491-493](../../internal/httpapi/api.go#L491-L493)).

The ordering is the point. `reply_to_seq > last_seq` and mention membership are checked *only on the insert path* ([messages.go:171-184](../../internal/storage/messages.go#L171-L184)). A mentioned member who left after the original send cannot turn the retry into a `409 mention_not_member`. A fresh UUID is generated before insert so the UUID salt and digest commit in one statement ([send_hash.go:64-74](../../internal/storage/send_hash.go#L64-L74), [messages.go:194-206](../../internal/storage/messages.go#L194-L206)).

### 3.2 Binary framing is a cross-language contract

The frame is `domain || uuid || len(text)||text || replyFlag||int64(reply) || mentionCount || [len||mention]... || metaFlag||len(meta)||meta` ([send_hash.go:12-58](../../internal/storage/send_hash.go#L12-L58)). Every variable-width field carries a big-endian length, so no field can be read as part of another. Mentions are sorted bytewise as `kind:sub` strings and rejected on duplicates ([messages.go:57-69](../../internal/storage/messages.go#L57-L69)). Metadata is canonicalized into a compact object with bytewise-sorted keys and no HTML escaping ([metadata.go:195-232](../../internal/storage/metadata.go#L195-L232), [metadata.go:234-262](../../internal/storage/metadata.go#L234-L262)). Absent metadata is encoded as `0x00 || int4(0)`, while an explicit empty object is `0x01 || int4(2) || '{}'` — they hash differently on purpose ([schema-v5.md:36](../decisions/schema-v5.md#L36)).

PostgreSQL computes the identical frame with core built-ins, requiring no `pgcrypto`: `sha256(bytea)`, `uuid_send(id)`, `int4send`, and `int8send` ([005_engine_readiness.sql:51-65](../../migrations/005_engine_readiness.sql#L51-L65)). For v4 rows the trailing bytes are the fixed no-reply/no-mention/no-metadata encoding, so the backfill is deterministic. The digest is constrained to lowercase 64-hex ([005_engine_readiness.sql:79](../../migrations/005_engine_readiness.sql#L79)).

### 3.3 The metadata parser is strict before it is canonical

`CanonicalizeMetadata` rejects invalid UTF-8, raw NUL, non-object top level, and bad Unicode escapes before parsing ([metadata.go:31-54](../../internal/storage/metadata.go#L31-L54)). The escape check reads raw bytes because `encoding/json` silently replaces a lone surrogate with U+FFFD; `\u0000` and unpaired surrogates are rejected explicitly ([metadata.go:72-107](../../internal/storage/metadata.go#L72-L107)). The recursive parser caps depth `6`, keys `64`, key bytes `64`, arrays `64`, nodes `128`, number magnitude `2^53-1`, and canonical bytes `4096`, and rejects duplicate keys at every depth ([metadata.go:12-22](../../internal/storage/metadata.go#L12-L22), [metadata.go:114-193](../../internal/storage/metadata.go#L114-L193)). SQL adds a coarser `pg_column_size(metadata) <= 8192` backstop because PostgreSQL normalizes JSONB spacing ([005_engine_readiness.sql:88-90](../../migrations/005_engine_readiness.sql#L88-L90)).

The residual risk is stated, not hidden: because the salt is the message UUID, an attacker with direct database read access can still mount a targeted dictionary attack against a short recalled word for one specific row; the digest never appears in HTTP responses, logs, metrics, or hints. An external HMAC pepper is a future v2 hardening ([schema-v5.md:79](../decisions/schema-v5.md#L79)).

**Invariant F2.** A send is identified by a 64-hex SHA-256 over a salted, length-prefixed binary frame; the same frame is produced by Go and by migration 005's built-in SQL functions. The digest is compared in constant time before reply/mention validation, so an identical retry after redaction returns the canonical `200`, and a changed payload returns `409 key_conflict` with no recalled plaintext retained.

## 4. Act III — The `-1` unread count and the HOT-update tax

### 4.1 The hot row must not be touched by receipts

F3.2 established that hot-room throughput is governed by contention on the `conversations` row ([06-one-clock-many-machines.md](06-one-clock-many-machines.md)). Every room mutation serializes on `conversations(app, id) FOR UPDATE` in its own statement so later statements see the prior lock holder's changes under `READ COMMITTED` ([conversations.go:449-464](../../internal/storage/conversations.go#L449-L464), [protocol.md:29](../contracts/protocol.md#L29)). `Send` follows that order, advances the sender's own `read_seq = GREATEST(read_seq, seq)` while it already holds the lock, and moves `last_activity_at` with `last_seq` ([messages.go:210-216](../../internal/storage/messages.go#L210-L216)).

`MarkRead` is the deliberate exception. Its single statement updates only the non-key column `read_seq` on one `members` row, which PostgreSQL locks with `FOR NO KEY UPDATE`; it takes **zero** row lock on `conversations` ([messages.go:390-392](../../internal/storage/messages.go#L390-L392)). Because `read_seq` is not indexed, the update is a HOT update: no index entry is rewritten. The same reasoning keeps `conversations.last_activity_at` unindexed — indexing either column would disable HOT on the two hottest write paths ([005_engine_readiness.sql:1-4](../../migrations/005_engine_readiness.sql#L1-L4), [schema-v5.md:44-56](../decisions/schema-v5.md#L44-L56)). Inbox listing pays for this with a per-caller sort: it drives from `members_principal_inbox(app, principal, conversation)` — a narrow, non-covering index that excludes mutable `read_seq` — joins `conversations` and the last message by primary key, and sorts by `(last_activity_at DESC, id DESC)` ([005_engine_readiness.sql:24](../../migrations/005_engine_readiness.sql#L24), [inbox.go:83-105](../../internal/storage/inbox.go#L83-L105)).

### 4.2 `EvalPlanQual` and the negative count

Under `READ COMMITTED`, a statement that waits on a row lock re-evaluates its qual against the newly committed tuple via `EvalPlanQual`, but it does **not** get a fresh snapshot of the whole statement. This produces a precise race:

1. Caller `alice` starts at `read_seq = 8` in a room at `last_seq = 10`. A `Send` by `alice` holds `conversations FOR UPDATE`, inserts `seq = 11`, updates `conversations.last_seq = 11` and `members.read_seq = 11`, and has not yet committed.
2. A concurrent `MarkRead(alice, 10)` starts under `READ COMMITTED`, observes `c.last_seq = 10` (so `10 <= 10` holds), and blocks on `alice`'s `members` row lock held by `Send`.
3. `Send` commits. `MarkRead` wakes; `EvalPlanQual` re-reads the newly committed `members` tuple (`read_seq = 11`), evaluates `GREATEST(11, 10) = 11`, and keeps the pre-wait `conversations` snapshot (`c.last_seq = 10`).
4. Returning raw `c.last_seq` would report `(read_seq=11, last_seq=10)` and compute `unread_count = 10 - 11 = -1`.

The `RETURNING m.read_seq, GREATEST(c.last_seq, m.read_seq)` clamp yields `last_seq = 11` and `unread_count = 0` ([messages.go:390-392](../../internal/storage/messages.go#L390-L392)). The same clamp is applied in `newReadState`, which every inbox row and every `MarkRead` response passes through, so the invariant holds even if a caller observes a later snapshot ([messages.go:362-375](../../internal/storage/messages.go#L362-L375), [inbox.go:133-134](../../internal/storage/inbox.go#L133-L134)).

On zero updated rows — `seq > last_seq`, a non-member, a missing room, or a cross-app room — storage first checks `EXISTS (SELECT 1 FROM members ...)`, so non-members and hidden rooms are `404 unavailable` before a valid member's bad `seq` is `400 invalid_request`; there is no room-existence oracle ([messages.go:393-403](../../internal/storage/messages.go#L393-L403), [api.go:563-565](../../internal/httpapi/api.go#L563-L565)). Advancing is monotonic; a smaller or equal `seq` is accepted without moving `read_seq` ([protocol.md:222](../contracts/protocol.md#L222)).

**Invariant F3.** `MarkRead` locks only `members.read_seq` with `FOR NO KEY UPDATE` and never locks `conversations`; `read_seq` and `last_activity_at` stay unindexed for HOT. `last_seq` returned to a client is always `GREATEST(c.last_seq, m.read_seq)`, so `unread_count >= 0` even under `EvalPlanQual` racing a same-user `Send`.

## 5. Act IV — The zombie group and the O(N²) self-FK trap

### 5.1 Hard delete plus a retirement ledger

`POST /v1/conversations/{id}/delete` requires `conversations:delete`, an empty body, a `group` room, and either an app-scoped `service` or a current `manager` ([api.go:336](../../internal/httpapi/api.go#L336), [api.go:1002-1014](../../internal/httpapi/api.go#L1002-L1014), [protocol.md:208](../contracts/protocol.md#L208)). Under `conversations ... FOR UPDATE`, storage deletes children FK-first — `outbox`, `messages`, `invitations`, `members` — then the conversation with `RETURNING provision_creator, client_key, provision_hash`, and inserts a retirement row when the key is non-null ([conversations.go:285-327](../../internal/storage/conversations.go#L285-L327)). There is no `deleted_at` state and no archive endpoint: repeat deletions, direct rooms, non-managers, non-members, and missing/cross-app rooms all collapse to `404 unavailable` ([schema-v5.md:60](../decisions/schema-v5.md#L60)).

`retired_provision_keys` is keyed by `(app, provision_creator, client_key)` and stores the original hash ([005_engine_readiness.sql:130-141](../../migrations/005_engine_readiness.sql#L130-L141)). `retiredProvisionKey` returns `ErrHidden` for an identical hash and `ErrConflict` for a different one ([conversations.go:333-347](../../internal/storage/conversations.go#L333-L347)). Keyless groups leave no retirement row. Restoration from a pre-upgrade backup can resurrect a deleted group or a retired key, so access and tombstones must be reconciled before reopening traffic ([schema-v5.md:84](../decisions/schema-v5.md#L84)).

### 5.2 All four `Create ⇄ DeleteGroup` interleavings

A `Create` checks retirement **before** insert as a fast path, on `sql.ErrNoRows` after `ON CONFLICT DO NOTHING`, and — critically — **after a successful insert** ([conversations.go:194-227](../../internal/storage/conversations.go#L194-L227)):

1. `Create` hits the live unique index and reads the live row before `DeleteGroup` commits → `200` (same hash) or `409 key_conflict` (different hash).
2. `DeleteGroup` commits before `Create` starts → the pre-check sees the retired key → `404 unavailable` or `409 key_conflict` without inserting.
3. `Create` hits `ON CONFLICT DO NOTHING`, then `DeleteGroup` commits before `Create`'s follow-up `SELECT id, provision_hash` → `sql.ErrNoRows` falls back to `retired_provision_keys` and returns `404` or `409` instead of a `503` ([conversations.go:202-220](../../internal/storage/conversations.go#L202-L220)).
4. The slow-creator case, diagrammed in §8.2: the pre-check sees nothing, another `Create` commits, `DeleteGroup` deletes and retires the key, and the slow `INSERT` succeeds after the delete commits. The mandatory post-insert `SELECT` on `retired_provision_keys` runs in a fresh `READ COMMITTED` snapshot, sees the committed retirement row, rolls back the inserted conversation, and returns `404` or `409` ([conversations.go:221-227](../../internal/storage/conversations.go#L221-L227)).

Without the post-insert check, interleaving 4 resurrects the zombie group. That is why it is mandatory even after a successful insert.

### 5.3 The self-FK and the two indexes

`messages_reply_to_fk` references `(app, conversation, seq)` from `(app, conversation, reply_to_seq)` with the default **`ON DELETE NO ACTION`**, never `RESTRICT` ([005_engine_readiness.sql:102-106](../../migrations/005_engine_readiness.sql#L102-L106)). `RESTRICT` checks per row mid-statement, so deleting a room's messages would collide with its own reply targets. `NO ACTION` defers the check to statement end, and because every referencing row is deleted in the same statement, it passes. The partial index `messages_reply_to_lookup ON messages (app, conversation, reply_to_seq) WHERE reply_to_seq IS NOT NULL` keeps the referencing-side referential-integrity check linear during deletion ([005_engine_readiness.sql:108-110](../../migrations/005_engine_readiness.sql#L108-L110)); point lookups still use the primary key `(app, conversation, seq)`. `reply_to_seq` is bounded `> 0 AND < seq` and validated against `last_seq` under the room lock ([005_engine_readiness.sql:80-82](../../migrations/005_engine_readiness.sql#L80-L82), [messages.go:171-173](../../internal/storage/messages.go#L171-L173)).

`invitations_conversation_lookup ON invitations (app, conversation)` is deliberately a **full**, not partial, index, because deletion and FK checks cover every invitation status, not just pending rows ([005_engine_readiness.sql:26-27](../../migrations/005_engine_readiness.sql#L26-L27)). Without it, room deletion scans invitations. Deadlock freedom is preserved because `MarkRead` touches only `members`, the worker touches only `outbox`, and every multi-table writer serializes on `conversations FOR UPDATE` first (room mutations then proceed `members -> invitations/messages -> outbox`, while `DeleteGroup` removes child tables in reverse FK order `outbox -> messages -> invitations -> members` while holding the exclusive room lock; [conversations.go:305-310](../../internal/storage/conversations.go#L305-L310), [schema-v5.md:68](../decisions/schema-v5.md#L68)).

**Invariant F4.** A deleted group's provision key is permanently retired; all four `Create ⇄ DeleteGroup` interleavings return `404 unavailable` (identical hash) or `409 key_conflict` (different hash), with a mandatory post-insert retirement check for the slow creator. The reply self-FK is `NO ACTION` with a partial index so one statement can delete the room; invitations carry a full `(app, conversation)` index so cleanup stays linear.

## 6. Act V — The silent recall in a pub/sub world

### 6.1 Redaction is a tombstone, not a deletion

`POST /v1/conversations/{id}/messages/{seq}/redact` requires `send`, current membership, and `msg.sender == caller` — managers and services have no moderation power ([api.go:344](../../internal/httpapi/api.go#L344), [protocol.md:232](../contracts/protocol.md#L232)). Under `conversations ... FOR UPDATE`, storage checks membership, evaluates the 30-second window, and confirms the sender ([messages.go:239-258](../../internal/storage/messages.go#L239-L258)). On redaction it clears `body`, `reply_to_seq`, `mentions`, and `metadata`, sets `redacted_at`, preserves `seq` and `send_hash`, leaves `last_activity_at` untouched, and inserts `message.redacted.v1` into outbox with `ON CONFLICT DO NOTHING` ([messages.go:269-285](../../internal/storage/messages.go#L269-L285)). A repeat recall by the sender is idempotent `200` even past 30 seconds and emits no second event; an expired window on a still-normal message is `409 recall_window_expired` ([messages.go:259-267](../../internal/storage/messages.go#L259-L267), [api.go:536-538](../../internal/httpapi/api.go#L536-L538)). SQL's `messages_redaction_state` check pins the two legal states: normal requires non-null bounded body, tombstone requires null body and empty reply/mentions/metadata ([005_engine_readiness.sql:91-101](../../migrations/005_engine_readiness.sql#L91-L101)).

Hint v1 keeps exactly seven fields and admits a second event type by value only: `message.created.v1` or `message.redacted.v1` ([hint.go:15-22](../../internal/broker/hint.go#L15-L22), [hint.go:40-42](../../internal/broker/hint.go#L40-L42)). The channel and payload shape are unchanged; the redaction hint is metadata-only and carries no body, sender, or key ([protocol.md:260](../contracts/protocol.md#L260)). `DecodeHint` is a strict walker that rejects duplicate keys, unknown fields, non-canonical UUIDs, a schema version other than `1`, and a timestamp that does not round-trip, so a malformed broker frame cannot forge a redaction ([hint.go:67-121](../../internal/broker/hint.go#L67-L121)).

### 6.2 Why a redaction hint is different from a creation hint

A creation hint at or below the cursor is already applied and ignored. A redaction hint matters at **any** `seq`: the message was already delivered, and it changed in place. `_on_hint` adds the seq to `pending_redactions` regardless of cursor position, while a creation hint only wakes catch-up when `seq > cursor` ([messaging.py:1012-1035](../../sdk/python/messaging.py#L1012-L1035)). `catch_up` runs `_sync_redactions`, which takes the lowest pending seq at or below the cursor, fetches the tombstone with `after=seq-1&limit=1`, and replaces the cached message in place via `_apply_redaction` without ever rewinding `cursor` ([messaging.py:1046-1051](../../sdk/python/messaging.py#L1046-L1051), [messaging.py:1238-1280](../../sdk/python/messaging.py#L1238-L1280)). `on_redaction` is delivered before the cache is mutated, so a callback failure stays retryable ([messaging.py:1262-1279](../../sdk/python/messaging.py#L1262-L1279)).

There is a second in-flight race: a history page that started before the redaction committed can return the old body. `_commit_one` checks `redacted_at` on the copy it is about to store; if the copy is live but a recall is pending, it keeps the recall pending so a subsequent hint or heal repairs it ([messaging.py:1204-1208](../../sdk/python/messaging.py#L1204-L1208)). The reference answer is canonical history, not the cached page.

### 6.3 The 35-second reconnect heal

Because Pub/Sub is at-most-once and a redaction creates no `seq` gap, a client that is offline when the hint is published has no signal. The SDK heals explicitly:

- When a stream is lost, `_record_terminal` anchors the heal window at the newest known `created_at` at that moment, keeping the *older* of competing anchors so messages learned afterward cannot shrink the window ([messaging.py:990-1000](../../sdk/python/messaging.py#L990-L1000), [messaging.py:1008-1010](../../sdk/python/messaging.py#L1008-L1010)).
- On reconnect it sets `_heal_due`, drops stale buffered sender ACKs, and refetches every cached unredacted message with `created_at >= anchor - 35s`, paging until the range is covered ([messaging.py:930-943](../../sdk/python/messaging.py#L930-L943), [messaging.py:1282-1328](../../sdk/python/messaging.py#L1282-L1328)).
- Every new stream owes a catch-up and a heal, even if the wait target is already met ([messaging.py:1488-1492](../../sdk/python/messaging.py#L1488-L1492)).
- `4403` and HTTP `404 unavailable` are terminal: a deleted room or lost membership does not reconnect ([messaging.py:1128-1131](../../sdk/python/messaging.py#L1128-L1131), [messaging.py:1495-1503](../../sdk/python/messaging.py#L1495-L1503), [messaging.py:817-818](../../sdk/python/messaging.py#L817-L818)).

The residual risk is honest: if a worker is unavailable for longer than roughly five seconds while a client is also offline across a redaction near the 30-second boundary, the 35-second window can miss the recall until the room is reopened through tail history ([schema-v5.md:82](../decisions/schema-v5.md#L82)).

**Invariant F5.** `message.redacted.v1` is the first mutable event: it is accepted at any `seq`, applied in place without rewinding the cursor, and emitted through `on_redaction`. A live copy with a pending recall is repaired from canonical history. On reconnect, `4409`, or `4503`, cached unredacted messages within 35 seconds of the drop-time anchor are refetched and healed; stale buffered sender ACKs are discarded; `4403` and HTTP `404 unavailable` are terminal.

## 7. Act VI — The invisible browser error

### 7.1 One parser, two allowlists

`internal/origin` exists so HTTP and WebSocket cannot drift. `CanonicalOrigin` accepts only `http://host[:port]` or `https://host[:port]`, lowercases the scheme and authority, rejects path/query/fragment/userinfo/wildcard, parses bracketed IPv6, and forbids leading-zero ports and ports above `65535` ([origin.go:18-55](../../internal/origin/origin.go#L18-L55)). `ParseAllowedOrigins` splits, trims, canonicalizes, and deduplicates, preserving first-seen order; an empty input is a nil allowlist ([origin.go:57-77](../../internal/origin/origin.go#L57-L77)). `NewAllowlist` ignores invalid entries so they can never authorize a request, and `MatchExact` permits an absent `Origin`, requires exactly one byte-equal canonical value, and rejects multiple or non-canonical headers ([origin.go:81-112](../../internal/origin/origin.go#L81-L112)). The edge delegates to the same parser ([config.go:98-101](../../internal/edge/config.go#L98-L101)); the two environment knobs are `CORS_ALLOWED_ORIGINS` and `WS_ALLOWED_ORIGINS` ([compose.yaml:77](../../compose.yaml#L77), [compose.yaml:112](../../compose.yaml#L112)).

An unset allowlist fails closed for every **present** `Origin` while still allowing an absent one, so a server-side SDK works without inventing an origin while a browser deployment must opt in explicitly ([schema-v5.md:72](../decisions/schema-v5.md#L72)).

### 7.2 Preflight before auth, errors with headers

`wrapCORS` is the outermost handler: `Handler` returns `a.wrapCORS(...)` around the `ServeMux` and its hand-written `405`/`404` wrapper ([api.go:283-284](../../internal/httpapi/api.go#L283-L284), [api.go:353-402](../../internal/httpapi/api.go#L353-L402)). The ordering is what makes the browser see a `409 key_conflict`:

1. Every response gets `Cache-Control: no-store` ([cors.go:56](../../internal/httpapi/cors.go#L56)).
2. Ops paths `/healthz`, `/readyz`, `/metrics` are checked first: absent `Origin` passes; any present `Origin` gets `403 {"error":"forbidden"}` with `Vary: Origin` and **no** `Access-Control-Allow-Origin`, without touching `/v1` metrics ([cors.go:18-25](../../internal/httpapi/cors.go#L18-L25), [cors.go:57-65](../../internal/httpapi/cors.go#L57-L65)).
3. On `/v1/*`, `Vary: Origin` is added before any match; an unlisted `Origin` is `403 forbidden` and recorded as a CORS rejection ([cors.go:67-81](../../internal/httpapi/cors.go#L67-L81)).
4. `OPTIONS` with `Access-Control-Request-Method` is handled **before auth** and before `ServeMux`'s `405`: valid method `GET`/`POST` and headers `Authorization`, `Content-Type`, `Accept` yield `204` with `Access-Control-Allow-Origin`, `Access-Control-Allow-Methods`, `Access-Control-Allow-Headers`, `Access-Control-Max-Age: 600`, and the preflight `Vary`; invalid method or header is `403` ([cors.go:27-51](../../internal/httpapi/cors.go#L27-L51), [cors.go:83-100](../../internal/httpapi/cors.go#L83-L100), [cors.go:11-16](../../internal/httpapi/cors.go#L11-L16)). Non-preflight `OPTIONS` with an allowed origin falls through to `405 method_not_allowed` with the exact ACAO.
5. For every other request the ACAO is set **before** `next.ServeHTTP`, so it is present on `2xx`, `4xx`, and `5xx` alike — including `409 key_conflict`, `409 recall_window_expired`, `404 unavailable`, and `503` ([cors.go:102-103](../../internal/httpapi/cors.go#L102-L103), [api.go:491-493](../../internal/httpapi/api.go#L491-L493), [api.go:536-538](../../internal/httpapi/api.go#L536-L538)).

`403 forbidden` is reserved exclusively for exact-origin CORS rejection; a missing or insufficient JWT scope is the stateless `403 scope_denied` produced in `authorize` ([api.go:446-455](../../internal/httpapi/api.go#L446-L455), [protocol.md:208](../contracts/protocol.md#L208)). That distinction is the whole point for the browser: a structured `scope_denied` body is readable by the allowed H5 origin, while an unlisted origin gets a header-less `forbidden` it cannot read.

**Invariant F6.** A canonical-origin parser is shared by HTTP CORS and WS admission. Preflight runs before auth and the `405` wrapper; ops routes fail closed for a present `Origin`; an allowed origin receives an exact ACAO and `Vary: Origin` on every status, never `*` and never `Access-Control-Allow-Credentials`; `403 forbidden` is exclusively CORS.

## 8. The diagrams

### 8.1 Schema v5 entities and the HOT-index boundary

Read the arrows: the two hot mutable columns `read_seq` and `last_activity_at` live on the hot rows and are intentionally unindexed (while `send_hash` is written once and immutable across redaction). The inbox index excludes `read_seq`; the reply index is partial; the invitation index is full.

```mermaid
flowchart LR
    C["conversations row: last_seq, last_activity_at, provision key"] -->|"FOR UPDATE serializes writers"| M["members rows: role, read_seq, joined_at"]
    C -->|"one FK-primary-key join"| MSG["messages: seq, created_at, send_hash, redacted_at"]
    MSG -->|"reply_to_seq self FK with NO ACTION"| MSG
    MSG -->|"same-transaction timestamp"| O["outbox: message.created.v1 or message.redacted.v1"]
    M -->|"narrow non-covering index"| IDX1["members_principal_inbox app,principal,conversation"]
    MSG -->|"partial index on non-null reply_to_seq"| IDX2["messages_reply_to_lookup"]
    C -->|"full index app,conversation"| INV["invitations"]
    C -->|"hard delete retires key"| RET["retired_provision_keys"]
    M -.->|"read_seq intentionally unindexed HOT update"| HOT["HOT boundary"]
    C -.->|"last_activity_at intentionally unindexed HOT update"| HOT
```

The dotted arrows are the design decision, not an omission: indexing either `read_seq` or `last_activity_at` would turn the two hottest writes into non-HOT updates with index churn ([005_engine_readiness.sql:1-4](../../migrations/005_engine_readiness.sql#L1-L4)).

### 8.2 The slow creator and the `EvalPlanQual` race

Two failure windows in one sequence. The first is the fourth `Create ⇄ DeleteGroup` interleaving; the second is `MarkRead` racing a same-user `Send` under `READ COMMITTED`.

```mermaid
sequenceDiagram
    autonumber
    participant C1 as Slow Create
    participant C2 as Other Create
    participant D as DeleteGroup
    participant DB as PostgreSQL
    participant MR as MarkRead caller
    participant S as Sender

    Note over C1,DB: Interleaving 4: post-insert retirement check
    C1->>DB: pre-check retired_provision_keys returns none
    C2->>DB: INSERT conversations ON CONFLICT DO NOTHING commits
    D->>DB: lock conversations FOR UPDATE
    D->>DB: delete outbox messages invitations members
    D->>DB: delete conversation and retire client_key
    DB-->>D: commit
    C1->>DB: INSERT conversations succeeds after delete commit
    C1->>DB: mandatory SELECT retired_provision_keys
    DB-->>C1: committed retirement row in fresh snapshot
    C1->>DB: rollback inserted conversation
    C1-->>C1: 404 unavailable same hash or 409 key_conflict different hash

    Note over MR,S: EvalPlanQual: MarkRead never locks conversations (starts at read_seq 8, last_seq 10)
    S->>DB: BEGIN conversations FOR UPDATE
    S->>DB: INSERT seq 11, SET last_seq 11 and members.read_seq 11
    MR->>DB: UPDATE members SET read_seq GREATEST(read_seq, 10) WHERE 10 <= c.last_seq (blocks on members)
    DB-->>S: commit (read_seq 11, last_seq 11)
    Note over DB: EvalPlanQual re-reads members read_seq 11 against pre-wait c.last_seq 10
    DB-->>MR: RETURNING 11, GREATEST(10, 11) = 11 (unread_count = 0)
    Note over MR,S: without the clamp unread_count would be 10 minus 11 equals -1
```

The mandatory post-insert check is at [conversations.go:221-227](../../internal/storage/conversations.go#L221-L227); the `MarkRead` statement is at [messages.go:390-392](../../internal/storage/messages.go#L390-L392).

### 8.3 Message lifecycle and the self-recall tombstone

```mermaid
stateDiagram-v2
    state "Uncommitted: client_key retry namespace" as Uncommitted
    state "Normal: body with optional reply mentions metadata" as Normal
    state "Tombstone: seq preserved body cleared" as Tombstone
    state "Window closed: normal message" as WindowClosed
    state "Created hint live" as HintCreated
    state "Redacted hint live" as HintRedacted
    state "Client cursor advanced" as ClientSynced
    state "Client tombstone applied in place" as ClientHealed

    [*] --> Uncommitted: send with client_key
    Uncommitted --> Normal: commit seq and post-lock created_at
    Normal --> HintCreated: outbox message.created.v1
    Normal --> Tombstone: sender recall inside 30 seconds
    Tombstone --> HintRedacted: outbox message.redacted.v1 once
    Normal --> WindowClosed: 30 seconds elapse
    WindowClosed --> WindowClosed: recall returns 409 recall_window_expired
    Tombstone --> Tombstone: repeat recall returns tombstone with no second event
    Normal --> Normal: identical retry returns canonical 200
    Normal --> Normal: changed payload returns 409 key_conflict
    HintCreated --> ClientSynced: creation hint advances cursor
    HintRedacted --> ClientHealed: live redaction hint updates seq at or below cursor
    Tombstone --> ClientHealed: reconnect heal inside 35 seconds when hint lost
    Tombstone --> ClientHealed: history refetch shows tombstone
```

### 8.4 Live redaction and the 35-second offline heal

```mermaid
sequenceDiagram
    autonumber
    participant S as Sender
    participant API as HTTP API
    participant DB as PostgreSQL
    participant W as Outbox worker
    participant R as Redis
    participant E as Edge
    participant CL as RoomSyncer

    S->>API: POST messages with client_key
    API->>DB: commit seq 7 with created_at
    DB-->>CL: history page shows normal message
    S->>API: POST messages 7 redact inside 30 seconds
    API->>DB: clear body set redacted_at insert redacted outbox row
    DB-->>W: claim redacted row
    W->>R: PUBLISH message.redacted.v1 seq 7
    R-->>E: channel message
    E-->>CL: hint with event_type message.redacted.v1
    CL->>API: GET messages after 6 limit 1
    API-->>CL: tombstone
    CL->>CL: emit on_redaction (before mutating cache)
    CL->>CL: replace message in place cursor unchanged

    Note over CL,R: Offline variant: hint published while socket is down
    CL->>CL: anchor newest known created_at at socket drop
    CL->>E: reconnect with fresh token and two-sided admission
    E-->>CL: ready
    CL->>CL: discard stale buffered sender ACKs
    CL->>API: refetch cached unredacted messages since anchor minus 35 seconds
    API-->>CL: page containing the tombstone
    CL->>CL: emit on_redaction then replace message in place
    Note over CL: 4403 and HTTP 404 unavailable are terminal
```

## 9. Annotated code-reading tour

Read this section with the files open at `56e13dc`. Each stop names the exact range, the question the code answers, and the trap it closes.

### 9.1 `migrations/005_engine_readiness.sql`: the six traps in one DDL file

- The unindexed-HOT comment and the two nullable adds ([005_engine_readiness.sql:1-11](../../migrations/005_engine_readiness.sql#L1-L11)). This is where the "do not index `read_seq` or `last_activity_at`" decision is recorded in the schema itself.
- Member read-state backfill and the narrow inbox index ([005_engine_readiness.sql:13-24](../../migrations/005_engine_readiness.sql#L13-L24)).
- The full invitation index, with the reason "group deletion and foreign key checks cover every status" ([005_engine_readiness.sql:26-27](../../migrations/005_engine_readiness.sql#L26-L27)).
- The message column changes (dropping `messages_body_check`, relaxing `body NOT NULL`, adding `mentions NOT NULL DEFAULT '{}'`, adding nullable `created_at`/`redacted_at`/`reply_to_seq`/`metadata`/`send_hash`) and the correlated created-at/send-hash backfill ([005_engine_readiness.sql:29-67](../../migrations/005_engine_readiness.sql#L29-L67)). The `COALESCE` ordering is the anti-clock-bomb proof.
- `SET NOT NULL` plus all named checks, including the `^[0-9a-f]{64}$` digest shape ([005_engine_readiness.sql:71-101](../../migrations/005_engine_readiness.sql#L71-L101)).
- The `NO ACTION` reply self-FK and its partial index ([005_engine_readiness.sql:102-110](../../migrations/005_engine_readiness.sql#L102-L110)). The inline comment says why `RESTRICT` is wrong.
- The activity backfill and finite check ([005_engine_readiness.sql:112-120](../../migrations/005_engine_readiness.sql#L112-L120)).
- The expanded outbox identifier check admitting both event types ([005_engine_readiness.sql:122-128](../../migrations/005_engine_readiness.sql#L122-L128)).
- The retirement ledger and its primary key ([005_engine_readiness.sql:130-141](../../migrations/005_engine_readiness.sql#L130-L141)).

The trap in the file is the ordering. Every `SET NOT NULL` and every check follows a backfill; reversing those two phases is exactly the migration clock bomb.

### 9.2 `internal/origin/origin.go`: one grammar, two consumers

- Package doc: "parses canonical web origins and matches them exactly for HTTP CORS and WebSocket admission checks" ([origin.go:1-2](../../internal/origin/origin.go#L1-L2)).
- `CanonicalOrigin` with strict port rules and bracketed IPv6 ([origin.go:18-55](../../internal/origin/origin.go#L18-L55)).
- `ParseAllowedOrigins`, including the nil-on-empty behavior ([origin.go:57-77](../../internal/origin/origin.go#L57-L77)).
- `NewAllowlist` skipping invalid entries ([origin.go:81-91](../../internal/origin/origin.go#L81-L91)).
- `MatchExact`: zero values allowed, one canonical byte-equal value required, multiple values rejected ([origin.go:93-112](../../internal/origin/origin.go#L93-L112)).

The trap is `canonical != values[0]` at [origin.go:102](../../internal/origin/origin.go#L102). A value that canonicalizes to a listed origin but is not itself canonical (for example an uppercase scheme) is rejected, not silently accepted. The edge delegates here through [config.go:98-101](../../internal/edge/config.go#L98-L101).

### 9.3 `internal/httpapi/cors.go` and `api.go`: the browser's view of an error

- The preflight constants and `isOpsPath` ([cors.go:11-25](../../internal/httpapi/cors.go#L11-L25)).
- `validPreflight`: exactly one `GET`/`POST` request method and only the three allowed request headers ([cors.go:27-51](../../internal/httpapi/cors.go#L27-L51)).
- `wrapCORS`: ops fail-closed branch, absent-origin pass-through, exact match, preflight `204`, and ACAO set before `next` ([cors.go:53-105](../../internal/httpapi/cors.go#L53-L105)).
- `Handler` and the outer `wrapCORS` call ([api.go:283-284](../../internal/httpapi/api.go#L283-L284), [api.go:353-402](../../internal/httpapi/api.go#L353-L402)).
- The room routes that F7.1 adds or touches: inbox, delete, members, read, send, history, redact ([api.go:332-351](../../internal/httpapi/api.go#L332-L351)).
- `authorize` and the stateless `403 scope_denied` ([api.go:405-456](../../internal/httpapi/api.go#L405-L456)).
- The error map: `409 key_conflict`, `409 recall_window_expired`, `409 reply_target_not_found`, `409 mention_not_member`, `404 unavailable` ([api.go:491-565](../../internal/httpapi/api.go#L491-L565)).
- The handlers themselves: inbox, delete, members, add, read, redact ([api.go:983-1000](../../internal/httpapi/api.go#L983-L1000), [api.go:1002-1014](../../internal/httpapi/api.go#L1002-L1014), [api.go:1016-1051](../../internal/httpapi/api.go#L1016-L1051), [api.go:1053-1091](../../internal/httpapi/api.go#L1053-L1091)).

The trap in `Handler` is that the `405`/`404` wrapper sits *inside* `wrapCORS`. An allowed origin still receives its ACAO on a hand-written `405` or `404`, because `wrapCORS` sets the header before the inner handler runs. Preflight is intercepted even earlier, before auth can return `401`.

### 9.4 `internal/storage/send_hash.go` and `metadata.go`: parity or bust

- The domain constant and the frame diagram in the comment ([send_hash.go:12-27](../../internal/storage/send_hash.go#L12-L27)).
- `ComputeSendHash`: UUID decode, length-prefixed text, flag+int64 reply, mention count, flag+length metadata, SHA-256, hex ([send_hash.go:28-58](../../internal/storage/send_hash.go#L28-L58)).
- `appendLengthPrefixed` and `newUUID` ([send_hash.go:60-74](../../internal/storage/send_hash.go#L60-L74)).
- Metadata bounds and the strict top-level checks ([metadata.go:12-54](../../internal/storage/metadata.go#L12-L54)).
- `validUnicodeEscapes`, reading raw bytes to catch what `encoding/json` silently repairs ([metadata.go:72-107](../../internal/storage/metadata.go#L72-L107)).
- The recursive parser with its depth/key/node/number caps ([metadata.go:109-193](../../internal/storage/metadata.go#L109-L193)).
- The canonical encoder: bytewise-sorted keys and the `appendCanonicalString` that escapes only quotes, backslashes, and C0 controls ([metadata.go:195-262](../../internal/storage/metadata.go#L195-L262)).

The trap is the last one. Changing `appendCanonicalString` to call `json.Marshal` on a string would reintroduce HTML escaping (`\u003c`, `\u003e`, `\u0026`), causing canonical metadata to diverge from standard JSON across `jsonb` round-trips and cross-language verifiers, while replacing binary `send_hash` framing with `json.Marshal` would break v4 `body` backfill parity against SQL.

### 9.5 `internal/storage/messages.go`: send, recall, read

- The `Message` tombstone shape and the `Send` input ([messages.go:21-41](../../internal/storage/messages.go#L21-L41)).
- `normalize`: text bounds, mention validation, bytewise sort, duplicate rejection, metadata canonicalization ([messages.go:45-75](../../internal/storage/messages.go#L45-L75)).
- `messageRow.message`: a redacted row returns only id, seq, sender, created-at, and redacted-at ([messages.go:98-115](../../internal/storage/messages.go#L98-L115)).
- `Send`: lock, fresh membership snapshot, then idempotency by digest before reply/mention checks ([messages.go:119-184](../../internal/storage/messages.go#L119-L184)).
- The insert/update/outbox trio with post-lock `statement_timestamp()` and `GREATEST` ([messages.go:194-223](../../internal/storage/messages.go#L194-L223)).
- `RedactMessage`: window evaluation, sender check, idempotent repeat, tombstone update, redaction outbox row ([messages.go:226-286](../../internal/storage/messages.go#L226-L286)).
- `HistoryPage`: a single MVCC snapshot distinguishes an authorized empty page from a hidden room ([messages.go:288-351](../../internal/storage/messages.go#L288-L351)).
- `ReadState`, `newReadState`, and the `GREATEST` clamp ([messages.go:362-375](../../internal/storage/messages.go#L362-L375)).
- `MarkRead`: the `FOR NO KEY UPDATE` update and membership disambiguation ([messages.go:377-411](../../internal/storage/messages.go#L377-L411)).

The trap in `Send` is line ordering: the digest comparison at [messages.go:156-158](../../internal/storage/messages.go#L156-L158) precedes the `reply_to_seq` and mention validation at [messages.go:171-184](../../internal/storage/messages.go#L171-L184). Moving the checks earlier would make a legitimate post-departure retry fail.

### 9.6 `internal/storage/conversations.go`: create, delete, retire

- The new F7.1 error constants ([conversations.go:27-29](../../internal/storage/conversations.go#L27-L29)).
- The provision hash over sorted `(kind, sub, role)` triples ([conversations.go:132-149](../../internal/storage/conversations.go#L132-L149)).
- `Create`: direct branch, keyed branch with pre-check, `ON CONFLICT DO NOTHING`, `ErrNoRows` fallback, and the mandatory post-insert check ([conversations.go:151-240](../../internal/storage/conversations.go#L151-L240)).
- `Join`: new members start fully read under `ON CONFLICT DO NOTHING` ([conversations.go:243-270](../../internal/storage/conversations.go#L243-L270)).
- `DeleteGroup`: lock, role gate, child-first deletes, `RETURNING`, retirement insert ([conversations.go:272-328](../../internal/storage/conversations.go#L272-L328)).
- `retiredProvisionKey`: identical hash → `ErrHidden`, different hash → `ErrConflict` ([conversations.go:330-347](../../internal/storage/conversations.go#L330-L347)).
- The lock helpers that keep `conversations` first in the order ([conversations.go:449-464](../../internal/storage/conversations.go#L449-L464)).
- `hidden`, which collapses missing rows to `ErrHidden` ([conversations.go:491-496](../../internal/storage/conversations.go#L491-L496)).

### 9.7 `internal/storage/inbox.go` and `members.go`: reading without leaking

- `InboxConversation` and its required/optional fields ([inbox.go:13-32](../../internal/storage/inbox.go#L13-L32)).
- The kind-bound cursor and direct-peer derivation ([inbox.go:34-74](../../internal/storage/inbox.go#L34-L74)).
- `ListConversations`: membership-driven query, `LEFT JOIN` on last message, keyset pagination, and `newReadState` per row ([inbox.go:76-151](../../internal/storage/inbox.go#L76-L151)).
- `Member` and `MemberPage` never expose `read_seq` ([members.go:15-24](../../internal/storage/members.go#L15-L24)).
- `AddMember`: membership check, read-seed insert, pending-invitation closure ([members.go:49-94](../../internal/storage/members.go#L49-L94)).
- `ListMembers`: service-vs-member anchor, lateral page, and `ErrHidden` for an invisible room ([members.go:96-165](../../internal/storage/members.go#L96-L165)).

The trap in `members.go` is the explicit `memberRole` check at [members.go:72-86](../../internal/storage/members.go#L72-L86): under `conversations ... FOR UPDATE`, an idempotent repeat (omitted or matching `role`) skips `INSERT` entirely so it preserves existing `read_seq` and `joined_at`, an explicit role mismatch returns `ErrAlreadyMember`, and only `sql.ErrNoRows` executes the plain `INSERT` seeding `read_seq = last_seq`. (By contrast, `Join` at [conversations.go:262-264](../../internal/storage/conversations.go#L262-L264) and `AcceptInvitation` at [invitations.go:269-271](../../internal/storage/invitations.go#L269-L271) use `ON CONFLICT DO NOTHING` because they always insert `role='member'`.)

### 9.8 `internal/broker/hint.go`: a narrow contract gets one more value

- The constants, now including `EventTypeMessageRedacted` ([hint.go:15-22](../../internal/broker/hint.go#L15-L22)).
- The seven-field `Hint` struct and `validEventType` ([hint.go:30-42](../../internal/broker/hint.go#L30-L42)).
- `Channel` validation and `EncodeHint` checks ([hint.go:44-65](../../internal/broker/hint.go#L44-L65)).
- `DecodeHint`'s strict token walker and exact timestamp round-trip ([hint.go:67-121](../../internal/broker/hint.go#L67-L121)).

The event type changes by *value*, not by shape. That is what lets the unchanged edge transport and the unchanged seven-field contract carry the first mutable event.

### 9.9 `sdk/python/messaging.py`: the client owns the heal

- The valid event-type set and the F7.1 client methods ([messaging.py:41](../../sdk/python/messaging.py#L41), [messaging.py:203-233](../../sdk/python/messaging.py#L203-L233)). The keyed `provision` and strict `send` payloads are at [messaging.py:105-113](../../sdk/python/messaging.py#L105-L113) and [messaging.py:176](../../sdk/python/messaging.py#L176). `delete_group` and `redact_message` carry explicit "never auto-retry an uncertain response" comments.
- The `RoomSyncer` contract: `on_redaction`, in-place replacement, no cursor rewind, 35-second window from server timestamps, `404 unavailable` terminal ([messaging.py:804-819](../../sdk/python/messaging.py#L804-L819)).
- Constructor state: heal anchor, pending redactions, unheld redactions, newest created-at ([messaging.py:821-854](../../sdk/python/messaging.py#L821-L854)).
- Reconnect setup: catch-up due, heal due, stale ACK clear ([messaging.py:930-950](../../sdk/python/messaging.py#L930-L950)).
- Terminal anchoring at socket drop and the minimum-anchor rule ([messaging.py:990-1010](../../sdk/python/messaging.py#L990-L1010)).
- `_on_hint`: redaction at any seq versus creation only above cursor ([messaging.py:1012-1035](../../sdk/python/messaging.py#L1012-L1035)).
- `catch_up` and the forward loop's empty-page and no-progress retries ([messaging.py:1046-1109](../../sdk/python/messaging.py#L1046-L1109)).
- `_history_page`: `404 unavailable` becomes a terminal failure ([messaging.py:1120-1140](../../sdk/python/messaging.py#L1120-L1140)).
- `_commit_one`: callback before cursor, pending-recall retention, message-ID dedup ([messaging.py:1178-1217](../../sdk/python/messaging.py#L1178-L1217)).
- Redaction sync: lowest pending seq, `after=seq-1&limit=1`, in-place replacement, `on_redaction` before mutation ([messaging.py:1230-1280](../../sdk/python/messaging.py#L1230-L1280)).
- The 35-second heal and refetch-since loop ([messaging.py:1282-1328](../../sdk/python/messaging.py#L1282-L1328)).
- `record_sent_message`: never jump the cursor ([messaging.py:1332-1349](../../sdk/python/messaging.py#L1332-L1349)).
- Reconnect policy: equal jitter, fresh token, every new stream owes catch-up and heal, terminal codes ([messaging.py:1445-1503](../../sdk/python/messaging.py#L1445-L1503)).

The trap is [messaging.py:997-999](../../sdk/python/messaging.py#L997-L999): the heal anchor is captured when the stream is *lost*, before any post-loss sender ACK can teach the client about a newer message. Anchoring at reconnect time with the then-newest message would shrink the window and miss a recall.

## 10. Hands-on local fault drills

These drills run against the disposable local Compose stack. The database volume is branch-scoped; the destructive SQL is confined to the lab. Do **not** run `tests/integration.py` against a shared database. Do not paste real tokens, room IDs, or passwords into shared logs.

### 10.0 Common setup

From the repository root:

```bash
command -v go >/dev/null || export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
make up
export PROJECT="$(make -s project)"
export COMPOSE_PROJECT_NAME="$PROJECT"
dc() { docker compose --env-file .local/dev.env -p "$PROJECT" "$@"; }
export APORT="$(dc port api 8090 | awk -F: '{print $NF}')"
export BASE="http://127.0.0.1:$APORT"
curl -fsS "$BASE/readyz" && echo
```

`make up` builds the image, runs `migrate` against PostgreSQL, then starts `api`, `worker`, and `edge` ([Makefile:30-31](../../Makefile#L30-L31), [compose.yaml:69-84](../../compose.yaml#L69-L84)). The Python helpers mint synthetic tokens with `.local/devissuer` ([smoke.py:19-73](../../scripts/smoke.py#L19-L73)):

```bash
.local/devissuer token .local/issuer human drill-human "join send history"
```

### 10.1 Drill 1 — CORS preflight and error-header probe

This drill proves that preflight succeeds before auth, that an ops-path `Origin` is rejected without a body, and that a structured `409` is readable by an allowed browser origin.

Start the API with an exact allowlist. The Compose variable is `CORS_ALLOWED_ORIGINS` ([compose.yaml:77](../../compose.yaml#L77)):

```bash
export CORS_ALLOWED_ORIGINS="https://h5.example.test"
dc up -d --force-recreate api
curl -fsS "$BASE/readyz" && echo
```

Probe the three cases:

```bash
echo "--- ops path with Origin ---"
curl -s -i "$BASE/metrics" -H "Origin: https://h5.example.test" | head -8
echo "--- preflight before auth ---"
curl -s -i -X OPTIONS "$BASE/v1/conversations" \
  -H "Origin: https://h5.example.test" \
  -H "Access-Control-Request-Method: POST" | head -10
echo "--- unauthenticated request with allowed Origin ---"
curl -s -i "$BASE/v1/conversations" -H "Origin: https://h5.example.test" | head -10
echo "--- unlisted Origin ---"
curl -s -i "$BASE/v1/conversations" -H "Origin: https://evil.example.test" | head -8
```

Expected: the ops-path request is `403 {"error":"forbidden"}` with `Vary: Origin`, `Cache-Control: no-store`, and **no** `Access-Control-Allow-Origin`; the preflight is `204` with `Access-Control-Allow-Origin: https://h5.example.test`, `Access-Control-Allow-Methods: GET, POST`, `Access-Control-Allow-Headers: Authorization, Content-Type, Accept`, `Access-Control-Max-Age: 600`, and the full preflight `Vary`, with no `401`; the unauthenticated `/v1` request is `401` but still carries the exact ACAO and `Vary: Origin`; the unlisted origin is `403 forbidden` with no ACAO ([cors.go:57-103](../../internal/httpapi/cors.go#L57-L103)).

Now read a real structured error from the browser's point of view. Provision a room, send with a `client_key`, recall it, and replay the identical payload with a changed `text`:

```bash
python3 - <<'PY'
import json, os, sys, urllib.error, urllib.request
sys.path.insert(0, "scripts"); sys.path.insert(0, "sdk/python")
from smoke import client

base = os.environ["BASE"]
admin = client("service", "drill-cors-admin", "provision")
sender = client("human", "drill-cors-sender", "join send history")
room = admin.provision("group", [
    {"kind": "human", "sub": "drill-cors-sender"},
], visibility="private", admission="managed")
sender.send(room, "cors-1", "original", metadata={"tag": "ok"})
sender.redact_message(room, 1)
req = urllib.request.Request(
    f"{base}/v1/conversations/{room}/messages",
    data=json.dumps({"client_key": "cors-1", "text": "changed", "metadata": {"tag": "ok"}}).encode(),
    headers={"Authorization": "Bearer " + sender.token(),
             "Content-Type": "application/json",
             "Origin": "https://h5.example.test"},
    method="POST",
)
try:
    urllib.request.urlopen(req)
except urllib.error.HTTPError as error:
    print("changed retry", error.code, json.load(error)["error"],
          "ACAO=", error.headers.get("Access-Control-Allow-Origin"),
          "Vary=", error.headers.get("Vary"))
PY
```

Expected: `changed retry 409 key_conflict ACAO= https://h5.example.test Vary= Origin` — the H5 client can read `key_conflict`. Reset the allowlist when finished: `unset CORS_ALLOWED_ORIGINS; dc up -d --force-recreate api`.

### 10.2 Drill 2 — 30-second recall, `send_hash` replay, and a backdated clock

This drill proves the tombstone replay, metadata canonicalization on retry, conflict on changed payload, and that the recall clock comes from `created_at`, not the current time.

```bash
ROOM=$(python3 - <<'PY'
import json, os, sys, urllib.request
sys.path.insert(0, "scripts"); sys.path.insert(0, "sdk/python")
from smoke import client

base = os.environ["BASE"]
admin = client("service", "drill-recall-admin", "provision")
sender = client("human", "drill-recall-sender", "join send history")
room = admin.provision("group", [
    {"kind": "human", "sub": "drill-recall-sender"},
], visibility="private", admission="managed")

sent = sender.send(room, "recall-key", "short <b>&</b>", metadata={"b": 1, "a": "<b>&</b>"})
print("sent", sent["seq"], sent["created_at"], file=sys.stderr)
# Replay with reordered metadata keys and \u003c Unicode escape -> canonical metadata matches!
raw_retry = b'{"client_key":"recall-key","text":"short <b>&</b>","metadata":{"a":"\\u003cb\\u003e&\\u003c/b\\u003e","b":1}}'
req = urllib.request.Request(
    f"{base}/v1/conversations/{room}/messages", data=raw_retry,
    headers={"Authorization": "Bearer " + sender.token(), "Content-Type": "application/json"},
    method="POST",
)
with urllib.request.urlopen(req) as resp:
    print("canonical retry seq", json.load(resp)["seq"], file=sys.stderr)
tomb = sender.redact_message(room, sent["seq"])
print("tombstone keys", sorted(tomb.keys()), file=sys.stderr)
print("retry after recall", sender.send(room, "recall-key", "short <b>&</b>", metadata={"a": "<b>&</b>", "b": 1}), file=sys.stderr)
try:
    sender.send(room, "recall-key", "CHANGED", metadata={"a": "<b>&</b>", "b": 1})
except Exception as error:
    print("changed payload", error.status, error.code, file=sys.stderr)

# Send a second unredacted message so we can backdate it past 30s and observe 409 recall_window_expired.
sent2 = sender.send(room, "recall-key-2", "still live")
print("sent2", sent2["seq"], file=sys.stderr)
print(room)
PY
)
```

Expected: both sends of `recall-key` return `seq=1` (even when `metadata` keys are reordered and `<` is `\u003c`-escaped); the tombstone has `id`, `seq`, `sender`, `created_at`, `redacted_at` and no `text`; the retry after recall returns the tombstone with `200`; the changed payload returns `409 key_conflict`.

Now backdate both rows' creation times by 5 minutes in the lab database, then attempt to recall `seq=2` (unredacted, expired) and re-recall `seq=1` (already redacted, idempotent):

```bash
dc exec -T db psql -U messaging -d messaging -v ON_ERROR_STOP=1 -v room="$ROOM" <<'SQL'
UPDATE messages
SET created_at = created_at - interval '5 minutes'
WHERE app = 'demo' AND conversation = :'room' AND client_key IN ('recall-key', 'recall-key-2');
SQL

ROOM="$ROOM" python3 - <<'PY'
import os, sys
sys.path.insert(0, "scripts"); sys.path.insert(0, "sdk/python")
from smoke import client

sender = client("human", "drill-recall-sender", "join send history")
room = os.environ["ROOM"]
print("repeat recall seq 1 past 30s -> idempotent 200:", sorted(sender.redact_message(room, 1).keys()))
try:
    sender.redact_message(room, 2)
except Exception as error:
    print("fresh recall seq 2 past 30s:", error.status, error.code)
PY
```

Expected: repeating recall on already-redacted `seq=1` returns `200` with the tombstone even past 30 seconds (the idempotent branch at [messages.go:259-265](../../internal/storage/messages.go#L259-L265)), while recalling unredacted `seq=2` past 30 seconds returns `409 recall_window_expired` because the window checks stored `created_at` under post-lock `statement_timestamp()` ([messages.go:249-252](../../internal/storage/messages.go#L249-L252)).

### 10.3 Drill 3 — lock-free `MarkRead` under a held room lock

This drill provisions a dedicated room containing `drill-reader`, sends `seq=1`, holds `conversations ... FOR UPDATE` in Terminal A, and proves that `MarkRead` still commits immediately in Terminal B while `Send` blocks.

First provision the room and send `seq=1`:

```bash
export READ_ROOM=$(python3 - <<'PY'
import sys
sys.path.insert(0, "scripts"); sys.path.insert(0, "sdk/python")
from smoke import client

admin = client("service", "drill-read-admin", "provision")
sender = client("human", "drill-read-sender", "join send history")
room = admin.provision("group", [
    {"kind": "human", "sub": "drill-read-sender"},
    {"kind": "human", "sub": "drill-reader"},
], visibility="private", admission="managed")
sender.send(room, "read-1", "hello reader")
print(room)
PY
)
echo "READ_ROOM=$READ_ROOM"
```

Terminal A holds the room lock on `$READ_ROOM`:

```bash
dc exec -T db psql -U messaging -d messaging -v ON_ERROR_STOP=1 -v room="$READ_ROOM" <<'SQL'
BEGIN;
SELECT id FROM conversations WHERE app='demo' AND id=:'room' FOR UPDATE;
SELECT pg_sleep(20);
COMMIT;
SQL
```

While Terminal A sleeps holding the row lock on `$READ_ROOM`, run Terminal B:

```bash
READ_ROOM="$READ_ROOM" python3 - <<'PY'
import os, sys, time
sys.path.insert(0, "scripts"); sys.path.insert(0, "sdk/python")
from smoke import client

reader = client("human", "drill-reader", "join history")
room = os.environ["READ_ROOM"]
started = time.monotonic()
state = reader.mark_read(room, 1)
print("mark_read", state, f"{time.monotonic() - started:.3f}s")
PY
```

Expected: `mark_read` returns in milliseconds with `{'read_seq': 1, 'last_seq': 1, 'unread_count': 0}`, while a `Send` against the same room blocks until Terminal A commits or its 5-second API context times out ([api.go:471](../../internal/httpapi/api.go#L471)). The reason is structural: `MarkRead`'s statement locks only the caller's `members` row with `FOR NO KEY UPDATE` and never locks `conversations` ([messages.go:390-392](../../internal/storage/messages.go#L390-L392)). If `MarkRead` waits here, the `FOR NO KEY UPDATE` boundary has been broken.

### 10.4 Drill 4 — hard group delete, retirement, and edge `4403`

This drill proves that a deleted keyed group cannot be resurrected and that an active socket terminates with `4403`. (Because `client_key` is permanently retired on deletion, the script suffixes the key with the current Unix timestamp so re-runs stay repeatable.)

```bash
python3 - <<'PY'
import json, os, sys, time, urllib.error, urllib.request
sys.path.insert(0, "scripts"); sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import LiveSubscription, WebSocketClosed

base = os.environ["BASE"]
edge_ws = os.environ.get("EDGE_WS", "ws://127.0.0.1:%s/v1/ws" % os.environ.get("MESSAGING_EDGE_WS_PORT", "18096"))
admin = client("service", "drill-delete-admin", "provision")
manager = client("human", "drill-delete-manager", "join send history conversations:delete")
members = [{"kind": "human", "sub": "drill-delete-manager", "role": "manager"}]
key = f"drill-delete-key-{int(time.time())}"
room = admin.provision("group", members, client_key=key)

subscription = LiveSubscription.open(edge_ws, manager.token(), room, timeout=10)
print("delete result (None = HTTP 204):", manager.delete_group(room))
try:
    subscription.ws.recv_text(timeout=20)
except WebSocketClosed as error:
    print("socket close", error.code, error.reason)

room_data = {"kind": "group", "visibility": "private", "admission": "managed",
             "client_key": key, "members": members}
for label, body in (
    ("identical create", room_data),
    ("changed create", {**room_data, "members": members + [
        {"kind": "human", "sub": "drill-other", "role": "member"},
    ]}),
):
    req = urllib.request.Request(
        base + "/v1/conversations", data=json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + admin.token(),
                 "Content-Type": "application/json"}, method="POST")
    try:
        urllib.request.urlopen(req)
        print(label, "unexpected 200")
    except urllib.error.HTTPError as error:
        print(label, error.code, json.load(error)["error"])
PY
```

Expected: `delete_group(room)` returns `None` (HTTP `204 No Content`); the socket closes `4403 not authorized` on the next revalidation or 15-second idle sweep; the identical create returns `404 unavailable` and the changed create returns `409 key_conflict` from `retired_provision_keys` ([conversations.go:321-326](../../internal/storage/conversations.go#L321-L326), [conversations.go:333-347](../../internal/storage/conversations.go#L333-L347)). The `RoomSyncer` treats `4403` as terminal and does not reconnect ([messaging.py:1495-1503](../../sdk/python/messaging.py#L1495-L1503)).

### 10.5 Cleanup

```bash
make down
# make reset   # also removes the branch-scoped volume
```

## 11. Supervisor walkthrough Q&A

Answer each in the order: invariant, mechanism, evidence, disproof.

### Q1. Why not add `created_at NOT NULL DEFAULT now()` in one statement?

**Model answer.** `now()` is transaction start, so every historical row would receive the migration instant. The 30-second recall rule would then reopen every ancient message for half a minute after upgrade, and inbox activity ordering would be wrong. The migration adds the column nullable, backfills from the correlated outbox row written in the same transaction as the message (falling back to `conversations.created_at`, then `statement_timestamp()`), and only then applies `SET NOT NULL` ([005_engine_readiness.sql:29-50](../../migrations/005_engine_readiness.sql#L29-L50), [005_engine_readiness.sql:71-74](../../migrations/005_engine_readiness.sql#L71-L74)). New writes stamp post-lock `statement_timestamp()` so lock wait cannot shorten the window ([messages.go:204-206](../../internal/storage/messages.go#L204-L206)).

**Disproof.** Add the column with `DEFAULT now()` on a table with an old message, then recall it immediately after migration; the recall succeeds when it should be expired. Backdate a row and observe that the window follows the stored `created_at`, not the migration time.

### Q2. Why a salted binary `send_hash` instead of comparing `body` text?

**Model answer.** After self-recall the body is gone, so text comparison cannot recognize an identical retry, and a changed retry must return `409 key_conflict` rather than allocate a new sequence. An unsalted digest of a short word is dictionary-attackable. The digest is SHA-256 over a length-prefixed binary frame salted with the message UUID, computed identically by Go and SQL built-ins, and compared in constant time before reply/mention validation ([send_hash.go:28-58](../../internal/storage/send_hash.go#L28-L58), [005_engine_readiness.sql:51-65](../../migrations/005_engine_readiness.sql#L51-L65), [messages.go:150-164](../../internal/storage/messages.go#L150-L164)). The salt prevents cross-row precomputed tables; the residual targeted-row dictionary risk is documented ([schema-v5.md:79](../decisions/schema-v5.md#L79)).

**Disproof.** Recalled row plus identical retry: a body comparison fails. Hash a v4 `body` containing `<b>&</b>` with Go's `json.Marshal` vs PostgreSQL JSON and observe the backfill digest mismatch; retry metadata with reordered keys or `\u003c` escapes without canonicalization and observe a false `409 key_conflict`. Remove the UUID salt and two rows with identical short text get the same digest.

### Q3. Why does `MarkRead` not take `conversations FOR UPDATE`, and how do you avoid `-1` unread?

**Model answer.** F3.2 showed the conversation row is the hot lock, so every receipt queuing behind every send would cap hot-room throughput. `MarkRead` updates only the unindexed `members.read_seq` under `FOR NO KEY UPDATE`, never the room row, keeping both paths HOT ([messages.go:390-392](../../internal/storage/messages.go#L390-L392), [005_engine_readiness.sql:1-4](../../migrations/005_engine_readiness.sql#L1-L4)). The negative count is an `EvalPlanQual` artifact: a concurrent same-user `Send` can commit `read_seq=11, last_seq=11` while `MarkRead` waits, and the re-check sees the new member tuple against the old room snapshot (`last_seq=10`). `GREATEST(c.last_seq, m.read_seq)` in `RETURNING` and in `newReadState` clamps the result ([messages.go:362-375](../../internal/storage/messages.go#L362-L375)).

**Disproof.** Hold `conversations FOR UPDATE` and show `MarkRead` blocks. Return raw `c.last_seq` under the interleaving above and observe `unread_count = -1`. Index `read_seq` and watch the HOT ratio fall.

### Q4. Why hard delete plus a retirement table, and why is the reply self-FK `NO ACTION`?

**Model answer.** A soft-deleted row keeps occupying the unique `(app, provision_creator, client_key)` index, so a late create either resurrects a zombie room or conflicts ambiguously. F7.1 deletes every child and the conversation, then records the key with its hash; a replay is `404 unavailable` (identical hash) or `409 key_conflict` (different hash) forever ([conversations.go:275-328](../../internal/storage/conversations.go#L275-L328), [conversations.go:333-347](../../internal/storage/conversations.go#L333-L347)). All four interleavings are covered, including the slow creator whose `INSERT` succeeds after the delete commits — hence the mandatory post-insert check ([conversations.go:221-227](../../internal/storage/conversations.go#L221-L227)). For the same one-statement delete, `RESTRICT` checks per row mid-statement and collides with reply targets; `NO ACTION` defers to statement end ([005_engine_readiness.sql:102-106](../../migrations/005_engine_readiness.sql#L102-L106)). A partial `messages_reply_to_lookup` keeps the RI check linear, while `invitations_conversation_lookup` is full because deletion covers every invitation status ([005_engine_readiness.sql:108-110](../../migrations/005_engine_readiness.sql#L108-L110), [005_engine_readiness.sql:26-27](../../migrations/005_engine_readiness.sql#L26-L27)).

**Disproof.** Add `deleted_at` and replay a keyed create; the unique index either blocks it or returns an unreadable row. Remove the post-insert check and drive interleaving 4; the zombie group appears. Switch the FK to `RESTRICT` and delete a room containing a reply; the delete fails. Make the invitation index partial on `status='pending'` and watch accepted invitations force a scan during deletion.

### Q5. Why does a redaction hint need different client handling from a creation hint?

**Model answer.** A creation hint at or below the cursor is already applied. A redaction changes a message the client already rendered, and it creates no `seq` gap, so there is no catch-up trigger if the hint is lost. `_on_hint` accepts a redaction at any seq, `_sync_redactions` fetches `after=seq-1&limit=1`, and `_apply_redaction` replaces the cached entry in place without rewinding the cursor ([messaging.py:1012-1035](../../sdk/python/messaging.py#L1012-L1035), [messaging.py:1251-1280](../../sdk/python/messaging.py#L1251-L1280)). If the hint was lost while offline, reconnect heals cached unredacted messages within 35 seconds of the drop-time anchor, and stale buffered sender ACKs are cleared so a pre-recall ACK cannot overwrite the tombstone ([messaging.py:1282-1328](../../sdk/python/messaging.py#L1282-L1328), [messaging.py:930-943](../../sdk/python/messaging.py#L930-L943)).

**Disproof.** Treat redaction like creation and ignore `seq <= cursor`; an offline recall never heals. Anchor the heal at reconnect using the newest message learned after the drop; the window shrinks and a boundary recall is missed. Keep a stale sender ACK and watch the tombstone get overwritten by the old body.

### Q6. Why must CORS headers appear on error responses, and why is preflight before auth?

**Model answer.** The browser reads `409 key_conflict` and `409 recall_window_expired` only if the response carries `Access-Control-Allow-Origin`; a happy-path-only CORS layer makes every structured error invisible. `wrapCORS` sets ACAO before calling the inner handler, so it is present on `2xx`, `4xx`, and `5xx`, and intercepts preflight before auth and `ServeMux`'s `405` wrapper ([cors.go:83-103](../../internal/httpapi/cors.go#L83-L103), [api.go:353-402](../../internal/httpapi/api.go#L353-L402)). Ops routes fail closed with `403 forbidden`, `Vary: Origin`, and no ACAO ([cors.go:57-65](../../internal/httpapi/cors.go#L57-L65)). `403 forbidden` is exclusively CORS, distinct from `403 scope_denied` from JWT scope checks ([api.go:446-455](../../internal/httpapi/api.go#L446-L455)).

**Disproof.** Move ACAO into the success branch and read a `409` from an allowed origin; the browser reports a CORS error instead of the code. Let auth run before preflight; a valid preflight returns `401`. Add an ACAO on `/metrics` for a present `Origin`; the metrics body becomes cross-origin readable.

## 12. What this chapter does not claim

This is teaching material for the F7.1 implementation verified locally at `56e13dc`, not a claim of benchmark performance or remote publication.

- **Teach-back, benchmark performance, or remote publication.** Local verification at `56e13dc` (owner-accepted on 15 December 2026) establishes only the bounded correctness and failure-ordering claims in the F7.1 evidence; it does **not** establish teach-back, a benchmark or throughput result, or remote publication, and no merge or tag SHA beyond `56e13dc`/`133b409` is claimed inside this chapter.
- **Production scale or multi-replica behavior.** The described lab is the disposable Compose stack. The synchronous large-room delete runs under a 5-second request context and is a documented residual risk ([schema-v5.md:80](../decisions/schema-v5.md#L80)).
- **Moderation powers or general editing.** Recall is sender-only within 30 seconds; manager/service moderation, group archiving, soft delete, undelete, retention sweeps, and cursor-expiration responses are deferred ([schema-v5.md:76](../decisions/schema-v5.md#L76)).
- **Exactly-once redaction delivery.** Redis Pub/Sub is at-most-once; the 35-second heal is a bounded recovery window, not a guarantee. A worker outage longer than about five seconds across a boundary recall can miss the event until tail history is reopened ([schema-v5.md:82](../decisions/schema-v5.md#L82)).
- **A stronger `send_hash` guarantee than stated.** The UUID salt blocks precomputed cross-row tables but not a targeted dictionary attack by an attacker with direct database read access; the digest is never exposed over HTTP, in logs, metrics, or hints ([schema-v5.md:79](../decisions/schema-v5.md#L79)).
- **F7.2 Core adapter integration or F8 durable consumers.** Those remain separately authorized ([protocol.md:272-278](../contracts/protocol.md#L272-L278)).

## 13. Evidence and acceptance

The verified code and test revision for this chapter is `56e13dc` (`56e13dc4d060d008f47ea0196c1451fc7643d1d0`) on branch `f7.1/engine-readiness`. Raw `make check` and `make verify` excerpts committed at `133b409` are [check-56e13dc.txt](../engineering/evidence/check-56e13dc.txt) and [integration-56e13dc.txt](../engineering/evidence/integration-56e13dc.txt), and the bounded claims and exit record are [F7.1 evidence](../engineering/evidence/F7.1.md) and [F7.1 handoff](../handoff/F7.1.md). The frozen contract is [schema-v5.md](../decisions/schema-v5.md) and [protocol.md:197-278](../contracts/protocol.md#L197-L278); the migration registry pins v5 with checksum `fbf02e3bae3c392c8af8ae9b5d55d49293593ba69c2e6ddb0c919f8d2c97ccd5` ([migrate.go:14-15](../../migrations/migrate.go#L14-L15), [migrate.go:67-82](../../migrations/migrate.go#L67-L82)). The constitution's status vocabulary is: IMPLEMENTED means source exists; TESTED names a check that ran; VERIFIED requires evidence for a bounded claim; PROPOSED is a design awaiting implementation or decision ([constitution.md:23](../engineering/constitution.md#L23)).

At `56e13dc`, F7.1 is **VERIFIED locally** within those bounded claims and **owner-accepted on 15 December 2026**: `make check` exited `0` with 242 top-level Go tests (+1,553 subtests) across 12 tested engine packages and 10 `f32proxy` Go tests (+30 subtests) under `-race`, 107/107 Python SDK tests, and 178/178 F3.1/F3.2 analysis and telemetry tests; `make verify` exited `0` with 4/4 smoke checks, 107/107 post-smoke SDK tests, and 94/94 real-PostgreSQL + real-Redis + real-edge integration tests in `381.611s`. These are correctness and failure-ordering results, not a benchmark. No merge or tag SHA beyond these commits is claimed inside this chapter; teach-back and remote push remain separate and pending.
