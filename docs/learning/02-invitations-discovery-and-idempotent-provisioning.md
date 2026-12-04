# Chapter 2 — The Room That Was Created Twice

> **Field guide, Chapter 2.** Prerequisite: [Chapter 1, the group-lifecycle chapter](01-group-lifecycle-and-revocation.md). This chapter reads the F1.2 implementation at verified revision `cbdfa9f` (`cbdfa9f056ba8d00565769df6948649cc1cb898e`) and explains why the code has the shape it has, not merely what it does. Every `file:line` reference in this chapter was checked against the tree at evidence commit `c8c8ccf`, where the F1.2 source is unchanged from `cbdfa9f`.

## 1. The story: one morning, four boundaries

At `09:14:00.004` UTC, `service:adapter` called `POST /v1/conversations` with `client_key=term-2026-12`, a public/open group, and two seed members. PostgreSQL committed the room and the seed rows. The response was lost at the proxy.

At `09:14:00.900` the adapter retried the same body. At `09:14:01.100` a student opened the public directory and started paging. At `09:14:03.000` a manager created a one-second invitation for Bob to a managed group. At `09:14:04.004` Bob's accept request was already queued behind a manager's revoke on the same conversation row, and the invitation's `expires_at` had just passed.

The four requests produced four different questions:

| Act | Request | The naive failure | The boundary that prevents it |
| --- | --- | --- | --- |
| I | Retry an uncertain keyed group create | A second room, or an orphan public room with no key mapping | Inline key columns, one atomic insert decision, a canonical fingerprint, and a fresh post-conflict lookup |
| II | Page through public groups | A directory that leaks activity, size, members, or content | A narrow `PublicConversation` shape, a structural `WHERE`, and a bounded keyset cursor |
| III | Accept an invitation after a lock wait | `now()` from transaction start admits an invitation that expired while queued | An unlocked invitee-bound pre-read, then `conversations ... FOR UPDATE`, then a new statement using `statement_timestamp()` |
| IV | Revoke or replay an invitation | A confused deputy, a false `204`, or a replay that re-admits or downgrades a manager | Conversation-nested revoke, truthful `409 invite_accepted`, uniform `404`, open-join closure, and membership-observing replay |

That is the chapter in miniature. The hard part was not adding a table or two. The hard part was making four independent operations agree on **which fact is authoritative**: the keyed row, the public structure, the post-lock clock, or the current membership row. Each act below derives one of those boundaries from a concrete failure.

The F1.2 design is recorded in [invitations-discovery.md:5-23](../decisions/invitations-discovery.md#L5-L23), the client contract in [protocol.md:47-81](../contracts/protocol.md#L47-L81), and the verified behaviour in [F1.2.md:7-25](../engineering/evidence/F1.2.md#L7-L25).

## 2. Act I — The duplicate room and the ghost-row trap

### 2.1 The retry that creates a second room

A keyless group create always allocates a new conversation. That is deliberate F0/F1.1 behaviour, not an accident: [conversations.go:208-211](../../internal/storage/conversations.go#L208-L211) inserts a fresh group row, and the contract states that "without `client_key`, group creation always allocates a new ID, including on retry" ([protocol.md:13](../contracts/protocol.md#L13)). A direct pair is different: it is canonical by the unordered pair, so a retry finds the existing room ([conversations.go:169-189](../../internal/storage/conversations.go#L169-L189)).

The failure appears when a **group** create commits and the caller never sees the response. The caller cannot distinguish "never committed" from "committed, response lost." Retrying a keyless create produces a second group with the same visibility, admission, and seed members, and a different ID. Both rooms are real. Both are public if the request said `visibility="public"`. Every later invitation, message, and cursor now has two candidate destinations.

The obvious fix is an idempotency table:

```text
conversations(id, kind, visibility, admission, ...)
provision_keys(app, creator, client_key, conversation_id, request_hash, ...)
```

It looks cleaner than polluting `conversations` with provisioning columns. It is also where the ghost-row trap lives.

### 2.2 Why a separate idempotency table risks orphan public rooms

A separate table turns one durable decision into **two writes with a gap between them**. There are three concrete ways the gap leaks a room:

1. **Commit the room, then record the key.** If the room insert commits before the key mapping, a crash, a conflict, or a failed second write leaves a public room that no key points to. A retry creates another one. The orphan is not merely wasted storage: it is discoverable, so it is a real directory entry that the adapter cannot explain or clean up safely.
2. **Reserve the key first, then create the room.** If the reservation is committed in its own transaction, a later room failure leaves a key row pointing at nothing. A retry sees "key exists" and either returns a broken `conversation_id` or reports a false conflict. If the reservation is rolled back, a concurrent retry can race in and create the room first, so the loser must be able to adopt the winner's row anyway.
3. **Commit a key reservation separately, then create the room.** If the reservation is committed before the room, the key insert can return zero rows because a reservation exists, while the reserved room has not committed or has already rolled back. A handler that treats zero rows as "I won" creates a room that the key does not own; a handler that treats zero rows as "the room exists" returns an ID that may never commit.

The common root is that the room and its key are two facts that must commit or roll back together. A separate table can be made correct with a shared transaction and careful post-conflict handling, but then it is no longer buying simplicity. F1.2 removes the gap entirely: **the conversation row is the key row**.

### 2.3 Inline provisioning columns and one insert decision

Migration 003 adds three nullable columns to `conversations`:

- `provision_creator`, the verified `service:<sub>` principal;
- `client_key`, the caller's durable key;
- `provision_hash`, the canonical request fingerprint.

The `CHECK` at [003_invitations_discovery_provisioning.sql:6-15](../../migrations/003_invitations_discovery_provisioning.sql#L6-L15) forces an all-or-nothing state. Either all three are `NULL` (a keyless room), or the row is a group, all three are present, the creator matches `^service:[A-Za-z0-9._-]{1,128}$`, the key matches `^[A-Za-z0-9._-]{1,128}$`, and the hash is exactly 64 lowercase hex characters. A direct pair cannot carry a key; a half-written keyed row cannot exist.

The uniqueness rule is a partial unique index:

```sql
CREATE UNIQUE INDEX conversations_provision_key
 ON conversations (app, provision_creator, client_key)
 WHERE client_key IS NOT NULL;
```

at [003_invitations_discovery_provisioning.sql:17-19](../../migrations/003_invitations_discovery_provisioning.sql#L17-L19). The namespace is `(app, provision_creator, client_key)`, not `(app, client_key)`: two different services may use the same human-readable key without colliding. Keyless rows are excluded from the index, so ordinary group creation is unaffected.

`Create` then makes exactly one decision:

```sql
INSERT INTO conversations(app,kind,visibility,admission,provision_creator,client_key,provision_hash)
VALUES ($1,'group',$2,$3,$4,$5,$6)
ON CONFLICT (app,provision_creator,client_key) WHERE client_key IS NOT NULL
DO NOTHING RETURNING id
```

at [conversations.go:190-194](../../internal/storage/conversations.go#L190-L194). There are only two outcomes:

- **The insert returns an ID.** This transaction owns a brand-new conversation. It seeds members in the same transaction ([conversations.go:215-220](../../internal/storage/conversations.go#L215-L220)) and commits. If seeding fails, the room and the key roll back together. There is no window in which the room exists without its key.
- **The insert returns no row.** The unique index has told us that another row with the same `(app, provision_creator, client_key)` exists. This transaction did **not** create a room. It must now read the winner's row and compare fingerprints.

The second outcome is why the next read is a separate statement. This is Statement 2, and under `READ COMMITTED` it gets a fresh snapshot:

```go
// The conflicting insert may have committed after the previous statement took its snapshot.
var existingHash string
err = tx.QueryRowContext(ctx, "SELECT id, provision_hash FROM conversations WHERE app=$1 AND provision_creator=$2 AND client_key=$3",
    app, creator, *c.ClientKey).Scan(&id, &existingHash)
```

at [conversations.go:195-199](../../internal/storage/conversations.go#L195-L199). That new snapshot is the point. If the winner committed after the loser's insert statement began, the loser's insert may have waited on the winner's uncommitted unique-index entry. The fresh `SELECT` sees the winner's committed row. If the read were folded into the same statement or a CTE, it could still see the pre-wait snapshot and miss the row. This is the same "two statements, not one" discipline as F1.1's lock-then-membership rule, applied to a unique-index wait instead of a row lock.

If the hashes match, the retry returns the original ID with `200` ([conversations.go:203-206](../../internal/storage/conversations.go#L203-L206)). If they differ, it returns `ErrConflict`, which the API maps to `409 key_conflict` ([conversations.go:203-204](../../internal/storage/conversations.go#L203-L204), [api.go:293-295](../../internal/httpapi/api.go#L293-L295)). If the first transaction rolled back during seeding, the loser's insert is free to proceed and returns its own ID; the test observes exactly one room and zero rows from the failed seed ([integration.py:1198-1211](../../tests/integration.py#L1198-L1211)).

### 2.4 The canonical fingerprint: order-independent, role-complete

The hash is computed before the transaction by `provisionHash` ([conversations.go:128-145](../../internal/storage/conversations.go#L128-L145)). It builds `[kind, sub, role]` triples, sorts them by `(kind, sub)`, and hashes the compact UTF-8 JSON:

```json
["group-provision-v1", "group", visibility, admission, [[kind,sub,role], ...]]
```

The version tag is part of the hash. A future provisioning format cannot silently collide with the v1 meaning.

Three normalizations make retries stable:

- **Member order is not semantics.** Sorting by `(kind, sub)` means `[alice, bob]` and `[bob, alice]` produce the same hash. The reference test sends a reordered member list and expects the original ID ([integration.py:1108-1109](../../tests/integration.py#L1108-L1109)).
- **An omitted role is `"member"`.** `validateMembers` normalizes `""` to `"member"` before hashing ([conversations.go:113-120](../../internal/storage/conversations.go#L113-L120)). An omitted role and an explicit `"member"` are therefore the same request, which the test also exercises ([integration.py:1108-1109](../../tests/integration.py#L1108-L1109)).
- **Roles are part of identity.** A changed role is a changed request. The hash includes the normalized role, so promoting or demoting a seed member changes the fingerprint and produces `409 key_conflict` ([integration.py:1122-1127](../../tests/integration.py#L1122-L1127)).

Duplicate `(kind, sub)` pairs are rejected **before** hashing ([conversations.go:106-123](../../internal/storage/conversations.go#L106-L123)). Without that check, the sort would contain two entries for the same principal with possibly different roles, and "which one is the member" would be ambiguous. Rejecting duplicates keeps the fingerprint a function of a set, not a multiset.

The client key itself is validated in `validateMembers` before any transaction or direct-pair lookup: [conversations.go:88-90](../../internal/storage/conversations.go#L88-L90). A key on a direct conversation, an explicit empty string, `null`, or a string outside the grammar is `400 invalid_request` before the canonical pair lookup. The test holds `conversations` under an `ACCESS EXCLUSIVE` lock while sending those requests, proving the pair lookup is never reached ([integration.py:1152-1163](../../tests/integration.py#L1152-L1163)).

### 2.5 Drift immunity: the retry does not read current membership

The most important consequence of inline hashing is what the retry **does not do**. On an identical keyed retry, `Create` reads only `id` and `provision_hash` from `conversations`. It never reads `members`. It never re-seeds. It never checks whether the original members are still present, whether they were promoted, or whether a newcomer joined. The response is the original ID.

That is why the fingerprint must describe the **request**, not the room's current state. A room's membership is allowed to drift after creation; the key identifies the creation request. The test creates a room, has one seed member leave, has a newcomer join, promotes the newcomer to manager, demotes the original manager to member, and then retries both the original body and the reordered body. Both retries return the original ID, and the mutated role map is unchanged ([integration.py:1112-1128](../../tests/integration.py#L1112-L1128)).

The same rule makes the uncertain-retry test meaningful: the first response body is deliberately discarded, the test looks up the committed ID directly in PostgreSQL, and the SDK retry returns that exact ID without creating a second room ([integration.py:1213-1229](../../tests/integration.py#L1213-L1229)).

**Invariant I1.** For a fixed `(app, provision_creator, client_key)`, at most one conversation row exists. An identical retry returns that row's ID; a different fingerprint returns `409 key_conflict`; a failed first transaction leaves no room and allows the waiting transaction to create exactly one. No conflict path writes a room or a member.

**Invariant I2.** The fingerprint is canonical and role-complete: member order and omitted-versus-explicit `"member"` do not change it; visibility, admission, any member, or any normalized role does. Current `members` is not an input to replay.

**How to disprove I1/I2.** Retry a committed keyed create after changing a member's role, or after that member leaves. If the retry returns a different ID, re-seeds members, or returns `409`, the fingerprint or replay path is wrong. Send two concurrent creates with the same key and different visibility; if both return `200` with different IDs, the unique index or conflict branch is wrong. The barrier test asserts one `200` plus one `409`, one stored row, and zero orphans ([integration.py:1185-1196](../../tests/integration.py#L1185-L1196)). Inject a member-seed failure into the first transaction; if the second transaction inherits a half-created room or the failed seed rows survive, the atomicity claim is false ([integration.py:1198-1211](../../tests/integration.py#L1198-L1211)).

## 3. Act II — The public directory that refuses to gossip

### 3.1 Visibility is eligibility, not access

F1.2 separates three questions that are easy to conflate:

- **Discovery:** may this room appear in the public directory?
- **Admission:** may a principal enter if it knows the ID?
- **Access:** may a member read history or send?

`visibility` answers the first. `admission` answers the second. Membership answers the third. They are independent, which produces a small matrix:

| Visibility | Admission | Appears in discovery | `POST /join` by ID | History after joining |
| --- | --- | --- | --- | --- |
| `public` | `open` | yes | yes | yes, as a member |
| `public` | `managed` | yes | no, `404` | no, not a member |
| `private` | `open` | no | yes | yes, as a member |
| `private` | `managed` | no | no, `404` | no, not a member |
| direct | n/a | no | n/a | only the two members |

The surprising row is `public/managed`: it is **listed** but not **joinable**. That is not a contradiction. Discovery is a directory of rooms that have chosen to be findable; admission is a separate policy that says an invitation is required. The test discovers a `public/managed` room and then gets `404 unavailable` for `history`, `send`, and `join` ([integration.py:1272-1274](../../tests/integration.py#L1272-L1274)). A `public/open` room is also not readable until the caller joins: history is `404` before `join`, then returns the retained message after `join` ([integration.py:1275-1277](../../tests/integration.py#L1275-L1277)).

This is the first "refuses to gossip" boundary. A directory entry is not a capability. The room's ID is public by design; its content and membership are not.

### 3.2 The exact public shape

`PublicConversation` has exactly five fields:

```go
type PublicConversation struct {
    ID         string `json:"id"`
    Kind       string `json:"kind"`
    Visibility string `json:"visibility"`
    Admission  string `json:"admission"`
    CreatedAt  string `json:"created_at"`
}
```

at [discovery.go:25-31](../../internal/storage/discovery.go#L25-L31). There is no `last_seq`, no member list, no member count, no message count, no name, and no description. The query selects exactly those five columns from `conversations` ([discovery.go:128-129](../../internal/storage/discovery.go#L128-L129)), and the test asserts the exact key set on every item ([integration.py:1254-1257](../../tests/integration.py#L1254-L1257)).

Why exclude `last_seq`? It is an activity counter. It changes on every send, so a directory that exposes it becomes a traffic monitor: an observer can watch a room's message rate without reading a single message. Why exclude member counts and member lists? They reveal size, growth, and identities, and they are not needed to decide whether to request an invitation. Why exclude history and message bodies? That is the content boundary that F0/F1.1 already enforce; discovery must not become a side door.

`created_at` is included because it is structural: it tells a directory reader how old a room is and it is the pagination key. It is formatted as UTC with exactly six fractional digits by `timestampFormat` ([discovery.go:15-17](../../internal/storage/discovery.go#L15-L17), [discovery.go:165](../../internal/storage/discovery.go#L165)). Migration 003 adds the column with `DEFAULT now()` and `CHECK (isfinite(created_at))` ([003_invitations_discovery_provisioning.sql:1-2](../../migrations/003_invitations_discovery_provisioning.sql#L1-L2)). Existing rows are backfilled with the migration transaction's `now()` timestamp, so a whole pre-F1.2 database can have many rows with the **same** `created_at`.

### 3.3 Keyset pagination: microsecond time plus UUID tie-break

The directory query orders by:

```sql
ORDER BY created_at DESC, id DESC
```

at [discovery.go:130](../../internal/storage/discovery.go#L130). The UUID tie-breaker is not decoration. If a migration backfilled twenty rooms with the same timestamp, ordering by `created_at` alone would leave their relative order undefined, and a keyset cursor built from the last row could skip or repeat rows between pages. `(created_at, id)` is a total order: timestamps may tie, UUIDs do not (within a table, the primary key is unique).

The cursor is a compact JSON object encoded as unpadded base64url:

```json
{"v":1,"t":1759578840004004,"id":"...","a":""}
```

`t` is `ts.UTC().UnixMicro()` ([discovery.go:45-49](../../internal/storage/discovery.go#L45-L49)). Microseconds matter because `created_at` is a PostgreSQL `timestamptz` with microsecond resolution. A second-resolution cursor would collide for rooms created in the same second; a millisecond cursor would still collide for rooms created in the same millisecond. The test writes timestamps that differ by exactly **one microsecond** and paginates with `limit=1`, asserting that every step returns the exact ID and the exact six-digit timestamp, with no skips and no duplicates ([integration.py:1279-1303](../../tests/integration.py#L1279-L1303)). It also writes four rooms with the **same** timestamp and asserts deterministic reverse-UUID order ([integration.py:1287-1300](../../tests/integration.py#L1287-L1300)).

The page query uses the last returned row as an exclusive bound (this is the no-admission/cursor branch):

```sql
AND (created_at, id) < ($2::timestamptz, $3::uuid)
```

at [discovery.go:137](../../internal/storage/discovery.go#L137). It requests `limit + 1` rows, returns at most `limit`, and if it saw the extra sentinel row, encodes a cursor from the last **returned** row ([discovery.go:160-166](../../internal/storage/discovery.go#L160-L166)). On the final page there is no sentinel, so `next_cursor` is omitted. That is how the client distinguishes "end of directory" from "empty next page" without a count query.

### 3.4 Cursor validation is a storage firewall

The cursor is attacker-controlled. `decodePageCursor` rejects, before any SQL:

- an empty cursor is the first page at the storage codec; the HTTP query parser never passes `cursor=` because it requires 1..256 characters, and a non-empty cursor longer than 256 characters or containing CR/LF is `400` ([discovery.go:55-60](../../internal/storage/discovery.go#L55-L60));
- non-canonical or padded base64url, because it uses `base64.RawURLEncoding.Strict()` ([discovery.go:61-64](../../internal/storage/discovery.go#L61-L64));
- duplicate JSON keys, because struct unmarshalling would silently keep the last one; the decoder walks tokens and tracks keys in `fields` ([discovery.go:65-96](../../internal/storage/discovery.go#L65-L96));
- non-string/non-number values ([discovery.go:84-89](../../internal/storage/discovery.go#L84-L89)), trailing tokens ([discovery.go:94-96](../../internal/storage/discovery.go#L94-L96)), a missing or wrong `v`, a non-UUID `id`, a non-canonical integer `t` (no leading zeros) ([discovery.go:98-103](../../internal/storage/discovery.go#L98-L103)), and exact field counts ([discovery.go:108-114](../../internal/storage/discovery.go#L108-L114));
- a `t` outside `0..253402300799999999` microseconds ([discovery.go:104-107](../../internal/storage/discovery.go#L104-L107)).

The upper bound is `9999-12-31T23:59:59.999999Z`, the last instant that round-trips cleanly through the timestamp format and stays inside the range the API is willing to hand to PostgreSQL. A forged value near `int64` maximum would otherwise become a `time.Time` far outside the API's 0001–9999 contract. Handing that to the driver is at best a meaningless row position and at worst a timestamp encoding/range failure; either way the request has reached storage, and a failure in the API's default branch becomes `503 storage_unavailable` and increments `messaging_storage_errors_total`. Repeated forged cursors become a cheap error and log generator. The bound converts all of it into a `400 invalid_request` with **zero** storage calls. The test sends a cursor with `t=9223372036854775807` plus malformed base64, wrong versions, bad UUIDs, and duplicate/unknown query parameters, and asserts `400` and an unchanged storage-error counter ([integration.py:1305-1335](../../tests/integration.py#L1305-L1335)).

Admission is bound into the cursor. Discovery's encoder always includes `a`, even when the filter is empty ([discovery.go:45-49](../../internal/storage/discovery.go#L45-L49)); the decoder requires exactly four fields when an admission pointer is supplied, and the `a` value must equal the current filter ([discovery.go:108-114](../../internal/storage/discovery.go#L108-L114)). A cursor minted under `admission=open` cannot be replayed under `admission=managed`; the test asserts `400` for exactly that mismatch ([integration.py:1269-1270](../../tests/integration.py#L1269-L1270)). The invitation lists decode with a nil admission pointer and require exactly three fields, so a four-field discovery cursor cannot be replayed there either. Without binding, a caller could use a cursor from one filtered view as a position in another, which would at best return a confusing page and at worst become a probing primitive for row order and existence. Binding makes the cursor a continuation token for **one** query shape, not a general row locator. The bounds close the `503` path; the admission binding closes the filter-probing path.

**Invariant I3.** `GET /v1/discover/conversations` returns only `kind='group' AND visibility='public'` rows in the caller's app, and each item exposes exactly `{id, kind, visibility, admission, created_at}`. It never returns private groups, direct conversations, message history, `last_seq`, member lists, or member counts, and it grants no `history`, `send`, or `join` authority.

**Invariant I4.** Discovery pages form a total, resumable order over `(created_at DESC, id DESC)` with microsecond cursors. Every cursor is bounded, exactly decodable, and bound to its admission filter. A malformed or out-of-range cursor is `400` before storage; it never becomes a `503` or a storage probe.

**How to disprove I3/I4.** Add `last_seq` or a member count to the response and see whether any test still passes; the exact-key assertion fails. Create a private group and a direct pair and see whether they appear; they must not. Write two rooms one microsecond apart and page with `limit=1`; if either is skipped or repeated, the cursor or tie-break is wrong. Send `t=9223372036854775807`; if the storage-error metric moves, the bound is not a firewall. Reuse an `open` cursor with `admission=managed`; if it returns a page, the admission binding is missing.

## 4. Act III — The invitation that expired in the lock queue

### 4.1 A pending, single-use resource

An invitation is a row with an identity and a lifecycle, not a boolean on the room:

```go
type Invitation struct {
    ID             string `json:"id"`
    ConversationID string `json:"conversation_id"`
    Inviter        string `json:"inviter"`
    Invitee        string `json:"invitee"`
    Status         string `json:"status"`
    CreatedAt      string `json:"created_at"`
    ExpiresAt      string `json:"expires_at"`
    ResolvedAt     string `json:"resolved_at,omitempty"`
}
```

at [invitations.go:18-27](../../internal/storage/invitations.go#L18-L27). The status is one of `pending`, `accepted`, `declined`, `revoked`, `expired`, or `superseded`; the schema enforces the set ([003_invitations_discovery_provisioning.sql:37-38](../../migrations/003_invitations_discovery_provisioning.sql#L37-L38)). The default TTL is 86,400 seconds; the accepted range is 1 to 604,800 seconds (seven days) ([invitations.go:12-16](../../internal/storage/invitations.go#L12-L16), [invitations.go:40-49](../../internal/storage/invitations.go#L40-L49)).

Three schema rules do most of the state work:

- `CHECK (expires_at > created_at)` — no zero or negative lifetime ([003_invitations_discovery_provisioning.sql:44](../../migrations/003_invitations_discovery_provisioning.sql#L44)).
- `CHECK (status <> 'accepted' OR expires_at > resolved_at)` — an accepted row cannot record a resolution at or after its expiry ([003_invitations_discovery_provisioning.sql:46](../../migrations/003_invitations_discovery_provisioning.sql#L46)).
- `CHECK ((status = 'pending') = (resolved_at IS NULL))` — pending means unresolved, and every terminal state means resolved ([003_invitations_discovery_provisioning.sql:47](../../migrations/003_invitations_discovery_provisioning.sql#L47)).

The partial unique index `invitations_one_pending` on `(app, conversation, invitee) WHERE status='pending'` allows at most one `pending` row per invitee per room ([003_invitations_discovery_provisioning.sql:50-52](../../migrations/003_invitations_discovery_provisioning.sql#L50-L52)). `CreateInvitation` lazily expires an overdue row before inserting, so a live pending invitation still blocks a fresh one. A terminal row does not block a fresh invitation. That is why an expired or declined invitation can be replaced without deleting history.

### 4.2 Why `now()` is the wrong clock

PostgreSQL's `now()` is `transaction_timestamp()`: it is fixed when the transaction begins and does not advance while the transaction waits. `statement_timestamp()` is the start time of the **current statement**; a new statement issued after a lock wait gets a new, later timestamp.

That difference is the whole Act III failure. Consider an accept transaction that begins at `09:14:00.004`, immediately performs an unlocked invitation pre-read, and then blocks on `conversations ... FOR UPDATE` behind an unrelated invitation mutation. The invitation expires at `09:14:03.000`; the blocker commits at `09:14:03.200`; the accept wakes at `09:14:03.300`. If the accept checks `expires_at > now()`, it compares against `09:14:00.004` and admits an invitation that expired three seconds ago. If it checks `expires_at > statement_timestamp()` **in a new statement after the lock**, it compares against `09:14:03.300` and correctly refuses. (If the blocker had been a revoke of *this* invitation, the status check would also reject it; the expiry example isolates the clock.)

The code is structured so that the clock check is always a later statement:

1. `lockInvitedGroup` performs an unlocked pre-read of the immutable conversation ID, bound to `(app, invite_id, invitee)`, then locks the conversation ([invitations.go:207-217](../../internal/storage/invitations.go#L207-L217)).
2. `AcceptInvitation` reads membership in a new statement ([invitations.go:234-237](../../internal/storage/invitations.go#L234-L237)).
3. It reads the invitation with `(expires_at > statement_timestamp()) AS live, statement_timestamp()` ([invitations.go:241-243](../../internal/storage/invitations.go#L241-L243)).
4. It writes `resolved_at = $5` using that post-lock timestamp, with a second `expires_at > $5` predicate ([invitations.go:261-263](../../internal/storage/invitations.go#L261-L263)).

`RevokeInvitation` follows the same shape: authorize (which locks), then a separate `SELECT status, expires_at <= statement_timestamp() AS overdue, statement_timestamp()` ([invitations.go:174-175](../../internal/storage/invitations.go#L174-L175)). `CreateInvitation` uses `statement_timestamp()` for both `created_at` and `expires_at` after the authorization lock ([invitations.go:144-148](../../internal/storage/invitations.go#L144-L148)). `Join` uses `statement_timestamp()` when it closes pending invitations ([conversations.go:244-247](../../internal/storage/conversations.go#L244-L247)).

The test makes the clock boundary observable. It creates an invitation with `ttl_seconds=4`, opens a transaction that holds `conversations ... FOR UPDATE`, submits accept, and proves the accept is already blocked while `query_start < expires_at` and `clock_timestamp() < expires_at` ([integration.py:1743-1764](../../tests/integration.py#L1743-L1764)). It then waits until PostgreSQL's clock has crossed `expires_at`, releases the lock, and asserts `404 unavailable`, zero membership, and the invitation still `pending` ([integration.py:1765-1767](../../tests/integration.py#L1765-L1767)). A pre-lock `now()` would have accepted it; the test would fail.

### 4.3 The unlocked pre-read, the lock order, and the deadlock argument

Why read the invitation before locking the conversation? Because the only fact needed to choose the lock target is the conversation ID, and that ID is immutable. The pre-read is:

```sql
SELECT conversation FROM invitations WHERE app=$1 AND id=$2 AND invitee=$3
```

at [invitations.go:211-212](../../internal/storage/invitations.go#L211-L212). It binds `invitee` to the caller. A caller who does not own the invitation gets `ErrHidden` before acquiring any room lock. That matters in two ways:

- **No cross-room lock DoS.** A wrong or guessed invite ID cannot make the caller lock an arbitrary conversation. The lookup is app-scoped and invitee-scoped; no row means no lock.
- **No invitation-first lock order.** If the code locked the invitation row first and then the conversation, it would create the order `invitations -> conversations`, which conflicts with every room mutation that locks the conversation first and then touches invitations. The pre-read deliberately takes no lock; the first lock is always `conversations(app, id) FOR UPDATE`.

After the conversation lock, the code follows the global hierarchy:

```text
conversations -> members -> invitations
```

`CreateInvitation` locks the conversation, checks the invitee's membership, then mutates invitations ([invitations.go:121-155](../../internal/storage/invitations.go#L121-L155)). `RevokeInvitation` locks the conversation, optionally reads the manager's member row, then reads and updates the invitation ([invitations.go:162-201](../../internal/storage/invitations.go#L162-L201)). `AcceptInvitation` and `DeclineInvitation` lock the conversation, read membership, then read and update the invitation ([invitations.go:223-267](../../internal/storage/invitations.go#L223-L267), [invitations.go:274-321](../../internal/storage/invitations.go#L274-L321)). `Join` locks the conversation, inserts membership, then closes pending invitations ([conversations.go:224-250](../../internal/storage/conversations.go#L224-L250)). `Leave` and `RemoveMember` never touch invitations, so they only need `conversations -> members`. No path holds an invitation lock while waiting for a conversation, and no path holds a member lock while waiting for a conversation. The order is acyclic, so these operations cannot deadlock against one another.

### 4.4 The SQL `CHECK` is the last line of defence

The application decides "live" with the post-lock statement clock. The schema independently refuses to store an accepted row whose recorded resolution is at or after expiry. The boundary is strict:

- `resolved_at = expires_at - 1µs` is accepted;
- `resolved_at = expires_at` is rejected with SQLSTATE `23514` (`check_violation`);
- `resolved_at = expires_at + 1µs` is rejected with `23514`.

The test proves all three by updating a real invitation inside subtransactions, catching `check_violation`, and rolling the whole probe back ([integration.py:1768-1799](../../tests/integration.py#L1768-L1799)). The probe is deliberately independent of the Go clock: it tests the constraint, not the handler. The handler test and the constraint probe together cover both layers. The handler must supply the real post-lock time; the constraint must reject any path that records an acceptance after its own stated resolution time.

**Invariant I5.** Every invitation mutation runs under explicit `READ COMMITTED` and acquires `conversations(app, id) FOR UPDATE` before reading or writing `members` or `invitations`. The only lock order is `conversations -> members -> invitations`; the invitation pre-read is unlocked and bound to `(app, invite_id, invitee)`.

**Invariant I6.** A `pending` invitation can become `accepted` only if the post-lock statement clock is strictly before `expires_at`, and the database refuses to store an accepted row with `expires_at <= resolved_at`. An accept queued past expiry returns `404` and writes no membership.

**How to disprove I5/I6.** Hold `conversations ... FOR UPDATE`, queue an accept on a live invitation, wait past `expires_at`, release, and see whether the accept returns `200` or inserts a member. If it does, the code used a pre-lock clock or checked expiry before the wait. Run the `-1/0/+1` microsecond probe; if `0` is accepted, the constraint uses `>=` instead of `>`. Reverse the lock order by locking an invitation first and then the conversation in two concurrent transactions; if they deadlock, the hierarchy claim is false.

## 5. Act IV — Confused deputies, false safety, and single-use replays

### 5.1 Revoke is conversation-nested

The revoke route is:

```text
POST /v1/conversations/{id}/invitations/{invite_id}/revoke
```

at [api.go:163](../../internal/httpapi/api.go#L163), not `POST /v1/invitations/{invite_id}/revoke`. The nesting is a confused-deputy defence.

A `service` with `invites:write` is app-scoped. It is allowed to create and revoke invitations for any group in its app, and creating or revoking does not make it a member. That is useful for an adapter that manages many rooms. It is also dangerous if the only input is an invitation ID: a service tricked into revoking an ID from room B through a request that mentions room A would have no reason to notice. The nested route forces the caller to name the conversation, and `RevokeInvitation` reads the invitation with `WHERE app=$1 AND conversation=$2 AND id=$3` ([invitations.go:174-175](../../internal/storage/invitations.go#L174-L175)). An invitation from another room is simply not found. The test creates a pending invitation in a second room and asserts that revoking it through the first room returns `404`, while both invitations remain `pending` ([integration.py:1443-1447](../../tests/integration.py#L1443-L1447)).

The same nesting also makes the authorization gate meaningful for humans and agents. `authorizeInvitationManager` locks the named conversation, requires `kind='group'`, and then, for a non-service caller, requires a current `role='manager'` member row ([invitations.go:88-103](../../internal/storage/invitations.go#L88-L103)). A service bypasses the member check by design, but it still has to name a real group in its app.

### 5.2 `409 invite_accepted` is safer than a false `204`

Revoking an accepted invitation returns `409 invite_accepted` ([invitations.go:179-181](../../internal/storage/invitations.go#L179-L181), [api.go:329-337](../../internal/httpapi/api.go#L329-L337)). It does **not** return `204`.

A `204` would be a lie with consequences. It would tell the operator "the invitation is revoked; access is gone." But acceptance is terminal, and if the invitee is still present, a membership row exists. Revocation is not removal. Even if the invitee later left, the invitation remains `accepted`, and revoking it is still not the operation that removes current access. The truthful answer is a conflict that points the caller at the other operation: use `POST /v1/conversations/{id}/members/remove` with `members:write`. The contract states this explicitly ([protocol.md:69](../contracts/protocol.md#L69)); the test asserts the `409` immediately after acceptance and separately verifies that replay preserves a promoted manager role ([integration.py:1547-1551](../../tests/integration.py#L1547-L1551)).

The same logic applies to decline: declining an accepted invitation while the invitee is a member returns `409 invite_accepted` ([invitations.go:301-303](../../internal/storage/invitations.go#L301-L303)). The operation is not silently ignored, because silence would be indistinguishable from success.

### 5.3 Non-managers get a uniform `404`, not a membership oracle

On create and revoke, `authorizeInvitationManager` runs **before** the invitee membership check and before the pending-invitation check ([invitations.go:127-151](../../internal/storage/invitations.go#L127-L151)). That ordering is the anti-enumeration boundary.

If the order were reversed, a non-manager member could learn things:

- `409 already_member` would reveal that the proposed invitee is already in the room.
- `409 invite_pending` would reveal that a live invitation already exists.
- A room-existence or direct-room distinction would let a scoped non-manager map the app's rooms without authority.

The stateless scope check is separate: a caller without `invites:write` or `invites:read` gets `403 scope_denied` before any room lookup, so that `403` is not a room oracle. Inside the storage gate, a scoped non-manager gets the same `404` as a missing room.

Instead, a non-manager member, a non-member, a missing room, a direct room, and a cross-app room all collapse into `ErrHidden`, which the API maps to `404 unavailable` ([invitations.go:92-102](../../internal/storage/invitations.go#L92-L102), [api.go:338-346](../../internal/httpapi/api.go#L338-L346)). The test exercises ordinary members and outsiders for create, revoke, room list, accept, and decline; the room-scoped operations return `404`, and accept/decline return `404` because those callers are not the invitee ([integration.py:1422-1428](../../tests/integration.py#L1422-L1428)). Direct, missing, and cross-app rooms produce the same `404` ([integration.py:1430-1442](../../tests/integration.py#L1430-L1442)). A `service` with `invites:write` can still create and revoke, but those operations do not make it a member and do not grant it `send` or `history` access ([integration.py:1401-1407](../../tests/integration.py#L1401-L1407)).

### 5.4 Open join closes the door behind the invitee

`POST /v1/conversations/{id}/join` is still the ordinary open-group join: lock the conversation, require `kind='group' AND admission='open'`, insert membership with `ON CONFLICT DO NOTHING` ([conversations.go:230-243](../../internal/storage/conversations.go#L230-L243)). Immediately after the membership write, it closes any pending invitation for that `(app, conversation, caller)`:

```sql
UPDATE invitations
SET status = CASE WHEN expires_at <= statement_timestamp() THEN 'expired' ELSE 'superseded' END,
    resolved_at = statement_timestamp()
WHERE app=$1 AND conversation=$2 AND invitee=$3 AND status='pending'
```

at [conversations.go:244-247](../../internal/storage/conversations.go#L244-L247). A live invitee who joins an open group therefore consumes the invitation as `superseded`; an overdue one becomes `expired`. The distinction is recorded, not erased.

Why do this? Because the invitation is a single-use admission path. If the invitee joined openly, then left or was removed, a still-pending invitation would be a second admission path that survives the first one. That would let the invitee re-enter through an invitation that was never accepted (or leave a stale pending invitation visible after joining and leaving), making the room's admission history ambiguous. Closing the invitation at join time means "you entered; the invitation is spent." The test creates a live invite and an overdue invite, joins both open rooms, and observes `superseded` and `expired` respectively; it then removes the member and confirms that accepting either invitation is `404` and does not re-admit ([integration.py:1569-1585](../../tests/integration.py#L1569-L1585)).

### 5.5 Removing an absent invitee is not cancelling an invitation

`RemoveMember` on an absent target is an idempotent membership no-op: it reads the target role, sees `sql.ErrNoRows`, commits, and returns `204` ([conversations.go:295-299](../../internal/storage/conversations.go#L295-L299)). It does **not** update `invitations`. The membership row and the invitation row are different resources with different lifecycles.

That is the correct default. Removing someone who is not in the room says nothing about whether an invitation should be cancelled. Cancelling an unaccepted invitation requires the explicit operation `POST /v1/conversations/{id}/invitations/{invite_id}/revoke`. The test removes an absent invitee, then confirms the pending invitation is still listed and can still be accepted ([integration.py:1537-1540](../../tests/integration.py#L1537-L1540)). An operator who wants to cancel an invitation must revoke it; a remove call is not a substitute.

### 5.6 Replay is a membership observation, not an admission

The most delicate rule is accepted-invitation replay. The code checks, in order:

1. If the invitation is `accepted` **and** the invitee is currently in `members`, return the stored invitation with `200` and commit, without inserting or updating anything ([invitations.go:247-249](../../internal/storage/invitations.go#L247-L249)).
2. If the invitation is not `pending`, or it is pending but no longer live, return `ErrHidden` (`404`) ([invitations.go:250-252](../../internal/storage/invitations.go#L250-L252)).
3. Otherwise, if the invitee is not already a member, insert membership as `role='member'` with `ON CONFLICT DO NOTHING` ([invitations.go:254-260](../../internal/storage/invitations.go#L254-L260)), then mark the invitation `accepted` with the post-lock time and the `expires_at > $5` predicate ([invitations.go:261-266](../../internal/storage/invitations.go#L261-L266)).

The consequences are exact:

- **Replay while the invitee is a member:** `200` with the original invitation. If the invitee was promoted to `manager`, the replay does not downgrade them. The test promotes Bob, replays the accept, and still sees `manager` ([integration.py:1549-1551](../../tests/integration.py#L1549-L1551)).
- **Replay while the invitee is absent:** `404 unavailable`, and the replay never re-admits. Bob leaves the room and gets `404` for both accept and decline ([integration.py:1552-1555](../../tests/integration.py#L1552-L1555)); service removal after accept likewise returns `404` on replay ([integration.py:1727-1730](../../tests/integration.py#L1727-L1730)).
- **Replay after an independent rejoin:** `200` again, because the invitation is `accepted` and the invitee is now in `members`; the code returns before any membership write. The test rejoins Bob through the open group, captures the `members` row's `xmin`, replays the old accept, and asserts the `xmin` is unchanged ([integration.py:1557-1566](../../tests/integration.py#L1557-L1566)). Not even an update to the same role is allowed, because that would create a new row version and rewrite the membership audit trail.
- **Decline after acceptance while a member:** `409 invite_accepted`; after leave/removal while absent: `404` ([invitations.go:298-306](../../internal/storage/invitations.go#L298-L306)).

The replay is therefore not an admission decision. It is a read of two current facts: the invitation is terminal-accepted, and the invitee is currently a member. The old invitation cannot create access a second time; it can only confirm that the invitee is currently a member, without distinguishing how that membership arose.

**Invariant I7.** Every room-scoped invitation operation is authorized against the named conversation and is a group; a non-manager member, non-member, missing room, direct room, and cross-app room all produce uniform `404 unavailable`. A service acting through `invites:write` or `invites:read` never becomes a member through those operations and gains no `send` or `history` authority.

**Invariant I8.** An invitation is single-use and membership-observing. Open join consumes a pending invitation as `superseded`/`expired`; removing an absent invitee does not consume it; accepted replay returns `200` only while the invitee is in `members`, never mutates `members`, and never downgrades a manager; accepted replay while absent is `404`.

**How to disprove I7/I8.** Call create, revoke, or room-list as an ordinary member; if the response distinguishes "invitee already a member" or "invite pending" from "room missing," the ordering is wrong. Revoke an invitation through a different room path; if it succeeds, the route is not nested correctly. Join an open group while a live invitation is pending, leave, and accept the old invitation; if it re-admits, `join` did not supersede it. Remove an absent invitee and see whether the pending invitation disappears; it must not. Replay an accepted invitation after promoting the invitee; if the role becomes `member` or the `members` `xmin` changes, replay is mutating membership.

## 6. The invariants, stated exactly

| ID | Invariant | Primary enforcement |
| --- | --- | --- |
| I1 | At most one conversation per `(app, provision_creator, client_key)`; identical retry returns the original ID, different fingerprint is `409`; no orphan room on conflict or rollback | [003:17-19](../../migrations/003_invitations_discovery_provisioning.sql#L17-L19), [conversations.go:190-207](../../internal/storage/conversations.go#L190-L207) |
| I2 | The provisioning hash is canonical and role-complete; member order and omitted-vs-explicit `member` do not change it; current `members` is not read on replay | [conversations.go:128-145](../../internal/storage/conversations.go#L128-L145), [conversations.go:195-206](../../internal/storage/conversations.go#L195-L206) |
| I3 | Discovery returns only public groups in the caller's app, with exactly five structural fields; no history, `last_seq`, members, or counts | [discovery.go:25-31](../../internal/storage/discovery.go#L25-L31), [discovery.go:128-129](../../internal/storage/discovery.go#L128-L129) |
| I4 | Discovery is a total `(created_at DESC, id DESC)` keyset with microsecond cursors, strict decoding, admission binding, and `0..253402300799999999` bounds | [discovery.go:45-116](../../internal/storage/discovery.go#L45-L116), [discovery.go:130-166](../../internal/storage/discovery.go#L130-L166) |
| I5 | Invitation mutations use `READ COMMITTED` and the lock order `conversations -> members -> invitations`; the invitee-bound pre-read is unlocked | [invitations.go:207-217](../../internal/storage/invitations.go#L207-L217), [invitations.go:121-155](../../internal/storage/invitations.go#L121-L155) |
| I6 | Accepted requires post-lock `statement_timestamp() < expires_at`; the schema rejects `expires_at <= resolved_at`; queued accept past expiry is `404` with no membership | [invitations.go:241-266](../../internal/storage/invitations.go#L241-L266), [003:46](../../migrations/003_invitations_discovery_provisioning.sql#L46) |
| I7 | Room-scoped invitation authority is group + service or current manager; all other cases are uniform `404`; a service acting through `invites:write`/`invites:read` never gains membership, send, or history | [invitations.go:88-103](../../internal/storage/invitations.go#L88-L103), [api.go:338-346](../../internal/httpapi/api.go#L338-L346) |
| I8 | Open join consumes pending invitations; remove-absent does not; accepted replay observes current membership, never mutates it, and never downgrades a manager | [conversations.go:244-249](../../internal/storage/conversations.go#L244-L249), [invitations.go:247-266](../../internal/storage/invitations.go#L247-L266) |
| I9 | Schema v3 is contiguous, checksum-pinned, and atomic; v1/v2 API instances refuse v3 and v3 refuses v1/v2 | [migrate.go:13-16](../../migrations/migrate.go#L13-L16), [migrate.go:83-186](../../migrations/migrate.go#L83-L186) |

## 7. Four diagrams

### 7.1 Diagram 1 — scopes, routes, and storage gates

This is the trust boundary a caller crosses. The JWT scope check is stateless; the storage gate is the final authority.

```mermaid
flowchart TD
    C["Caller credential: app, kind, sub, scopes"] --> S{"Required scope present?"}
    S -- "no" --> E403["403 scope_denied"]
    S -- "yes" --> R{"Which operation?"}

    R -- "POST /v1/conversations" --> P["provision, service only"]
    P --> P1["Storage gate: client_key grammar, service creator, canonical hash"]
    P1 --> P2["conversations partial unique index on app, provision_creator, client_key"]

    R -- "GET /v1/discover/conversations" --> D["discover, any principal kind"]
    D --> D1["Storage gate: app + kind=group + visibility=public"]
    D1 --> D2["Five-field PublicConversation, no last_seq, no members, no history"]

    R -- "invitation room routes" --> I["invites:read or invites:write, any kind"]
    I --> I1{"Storage gate: group and service or current manager?"}
    I1 -- "no" --> E404["404 unavailable"]
    I1 -- "yes" --> I2["invitations: pending and live for lists; empty body for revoke"]

    R -- "accept or decline" --> J["join, any kind"]
    J --> J1{"Storage gate: invitee equals caller?"}
    J1 -- "no or inactive" --> E404
    J1 -- "accept" --> J2["live pending: role=member + accepted 200; accepted member replay: 200"]
    J1 -- "decline" --> J3["live pending or declined: 204; accepted member: 409 invite_accepted"]

    R -- "members/remove or members/role" --> M["members:write, service only"]
    M --> M1["Storage gate: conversation, member, last-manager rule"]
    M1 --> M2["Removal does not cancel an invitation"]
```

Two details are worth memorizing. `provision` and the two management routes are `serviceOnly` at the HTTP layer ([api.go:153-157](../../internal/httpapi/api.go#L153-L157)); the invitation routes are not, because a human or agent manager may hold `invites:write`. And a `public/managed` group reaches `D2` but never `J2` without an invitation; discovery and admission are different gates.

### 7.2 Diagram 2 — the keyed provisioning race

This is the barrier shape of `test_concurrent_keyed_provision_identical_and_conflicting` and `test_concurrent_keyed_provision_rolls_back_seed_failure` ([integration.py:1168-1211](../../tests/integration.py#L1168-L1211)). A and B use the same key; only one conversation row can exist.

```mermaid
sequenceDiagram
    autonumber
    participant A as Adapter A
    participant B as Adapter B
    participant API as HTTP API
    participant DB as PostgreSQL 15

    A->>API: POST /v1/conversations client_key=k, fingerprint H
    API->>DB: INSERT conversations ... ON CONFLICT DO NOTHING RETURNING id
    DB-->>API: id C1, uncommitted
    API->>DB: INSERT seed members for C1
    B->>API: POST /v1/conversations client_key=k, fingerprint H or H2
    API->>DB: INSERT ... ON CONFLICT DO NOTHING RETURNING id
    Note over DB: B waits on A's uncommitted unique-index entry

    alt A commits
        A->>DB: COMMIT
        DB-->>A: 200 id C1
        DB-->>B: INSERT returns no row
        API->>DB: SELECT id, provision_hash WHERE key, new statement
        DB-->>API: C1, H
        alt H2 equals H
            API-->>B: 200 id C1, members never read
        else H2 differs
            API-->>B: 409 key_conflict, zero writes
        end
    else A rolls back during seed
        A->>DB: ROLLBACK, room and key both gone
        DB-->>B: INSERT returns id C2
        API->>DB: INSERT seed members for C2
        API->>DB: COMMIT
        API-->>B: 200 id C2, no orphan C1
    end
```

What to read off the diagram:

- The unique index is the arbiter. There is no separate mapping row to leak.
- B's post-conflict `SELECT` is a **new statement** under `READ COMMITTED`, which is why it can see A's committed row ([conversations.go:195-199](../../internal/storage/conversations.go#L195-L199)).
- On A's rollback, B's insert proceeds and returns its own ID. The failed seed rows are gone with C1.
- The identical branch never reads `members`; the mutated-membership test is the proof ([integration.py:1112-1128](../../tests/integration.py#L1112-L1128)).

### 7.3 Diagram 3 — the invitation state machine

The six states are the schema statuses. The self-loops are the idempotent or replayable operations.

```mermaid
stateDiagram-v2
    state "pending" as Pending
    state "accepted" as Accepted
    state "declined" as Declined
    state "revoked" as Revoked
    state "expired" as Expired
    state "superseded" as Superseded

    [*] --> Pending: create on a managed or open group
    Pending --> Accepted: accept before expires_at
    Pending --> Declined: decline before expires_at
    Pending --> Revoked: revoke by manager or service before expires_at
    Pending --> Expired: lazy transition after expiry
    Pending --> Superseded: invitee joins an open group
    Pending --> Expired: open join after expiry

    Accepted --> Accepted: replay while invitee is in members
    Declined --> Declined: repeat decline returns 204
    Revoked --> Revoked: repeat revoke returns 204
    Expired --> Expired: repeat revoke returns 204
    Superseded --> Superseded: repeat revoke returns 204

    note right of Accepted
      Revoke returns 409 invite_accepted.
      Replay while absent returns 404 and never re-admits.
      Independent rejoin makes replay 200 without touching members.
    end note

    note left of Pending
      Lists return only live pending rows and write nothing.
      An overdue row stays physically pending until revoke, re-invite, or join resolves it.
    end note
```

The two edges that answer the common exam question are both at `Pending`: accept is allowed only before expiry, and open join consumes the invitation rather than leaving it dangling. `Accepted` is not a path back to `Pending`; a fresh invitation is a new row.

### 7.4 Diagram 4 — lock-queued expiry and the accept/revoke race

This combines `test_accept_and_revoke_orderings` ([integration.py:1626-1648](../../tests/integration.py#L1626-L1648)), `test_concurrent_accept_replays_same_invitation` ([integration.py:1650-1661](../../tests/integration.py#L1650-L1661)), and `test_accept_waits_past_expiry_and_strict_microsecond_boundary` ([integration.py:1743-1799](../../tests/integration.py#L1743-L1799)).

```mermaid
sequenceDiagram
    autonumber
    participant INV as Invitee accept
    participant MGR as Manager revoke
    participant DB as PostgreSQL 15

    Note over INV: BEGIN READ COMMITTED, now() frozen at transaction start
    INV->>DB: SELECT conversation FROM invitations WHERE app, id, invitee
    DB-->>INV: conversation C, unlocked pre-read
    INV->>DB: SELECT kind FROM conversations WHERE app, id FOR UPDATE
    Note over INV,DB: accept queues behind the room writer

    alt Revoke wins the queue
        MGR->>DB: lock conversations FOR UPDATE, then update invitation
        MGR->>DB: COMMIT status=revoked
        DB-->>INV: conversation lock granted
        INV->>DB: membership read, then status & expires_at > statement_timestamp()
        DB-->>INV: status=revoked (rejected by status != pending)
        Note over INV: 404 unavailable, zero membership writes
    else Accept wins the queue
        DB-->>INV: conversation lock granted
        INV->>DB: membership read, then invitation live check
        INV->>DB: INSERT member ON CONFLICT DO NOTHING
        INV->>DB: UPDATE invitation accepted, resolved_at=post-lock time
        INV->>DB: COMMIT
        MGR->>DB: lock granted, read status
        DB-->>MGR: status=accepted
        Note over MGR: 409 invite_accepted, access still exists
    end

    Note over INV,DB: If the queue wait crosses expires_at, the post-lock statement sees live=false even though the invitation was live when accept began. now() would have used the pre-wait clock and admitted it.
```

The diagram is deliberately two-clock. `now()` is fixed at `BEGIN`, before the wait. The live check is a **new statement after** the lock, so its `statement_timestamp()` is after the wait. The `Accepted` branch records that same post-lock time, and the schema's `expires_at > resolved_at` check is the backstop.

## 8. Annotated code-reading tour

Read this section with the files open. Each stop names the exact range, the question the code answers, and the trap it closes.

### 8.1 Migration 003: the shape of a keyed room and an invitation

Start with the `ALTER TABLE` at [003_invitations_discovery_provisioning.sql:1-15](../../migrations/003_invitations_discovery_provisioning.sql#L1-L15):

- `created_at timestamptz NOT NULL DEFAULT now() CHECK (isfinite(created_at))` gives every room a pagination key and refuses non-finite timestamps.
- `provision_creator`, `client_key`, `provision_hash` are nullable and `COLLATE "C"`. The C collation makes bytewise comparison and indexing predictable for the ASCII grammar.
- The `conversations_provision_fields` check is an all-or-nothing state machine. `num_nonnulls(...) = 0` is a keyless room. The other branch requires `kind='group'`, all three fields, a `service:` creator, the key grammar, and a 64-hex hash. A direct pair cannot be keyed, and a half-written keyed row cannot exist.

Then the indexes:

- `conversations_provision_key` is the partial unique index on `(app, provision_creator, client_key) WHERE client_key IS NOT NULL` ([003:17-19](../../migrations/003_invitations_discovery_provisioning.sql#L17-L19)). This is the concurrency arbiter for Act I.
- `conversations_public_page` and `conversations_public_admission_page` are partial indexes on the exact discovery predicates and order: `(app, created_at DESC, id DESC)` and `(app, admission, created_at DESC, id DESC)`, both `WHERE kind='group' AND visibility='public'` ([003:21-27](../../migrations/003_invitations_discovery_provisioning.sql#L21-L27)). The query's `ORDER BY` matches the index order, so the page is an index scan rather than a sort.

The `invitations` table is at [003:29-48](../../migrations/003_invitations_discovery_provisioning.sql#L29-L48):

- `PRIMARY KEY (app, id)` makes the invitation ID app-scoped. The same UUID can exist in another app without collision.
- `FOREIGN KEY (app, conversation) REFERENCES conversations (app, id)` uses the composite key, so an invitation cannot point at a conversation in another app.
- `invitee` and `inviter` both carry the typed-principal regex, so a malformed principal is rejected by the database even if an application path forgets to validate.
- `status` is constrained to the six states; `created_at` and `expires_at` must be finite and ordered; `resolved_at` must be finite if present; accepted must resolve strictly before expiry; and pending must be exactly the unresolved state.
- The three indexes at [003:50-60](../../migrations/003_invitations_discovery_provisioning.sql#L50-L60) serve the three access paths: one live pending per `(app, conversation, invitee)`, incoming pending by `(app, invitee, created_at DESC, id DESC)`, and room pending by `(app, conversation, created_at DESC, id DESC)`. All three are partial on `status='pending'`, so terminal rows do not bloat the hot path.

### 8.2 `migrate.go`: ordered, checksum-pinned, atomic

Read the registry first:

- `MinSupportedVersion = MaxSupportedVersion = 3` ([migrate.go:13-16](../../migrations/migrate.go#L13-L16)).
- The three embedded SQL files ([migrate.go:40-47](../../migrations/migrate.go#L40-L47)).
- The ordered `registry` ([migrate.go:56-60](../../migrations/migrate.go#L56-L60)).
- `newMigration` computes the SHA-256 hex at registration ([migrate.go:62-74](../../migrations/migrate.go#L62-L74)). The checksums in evidence are therefore properties of the exact bytes, not manually maintained strings.

`Apply` is the interesting part, in five passes:

1. **Transaction and advisory lock.** `BeginTx` names `READ COMMITTED` ([migrate.go:87](../../migrations/migrate.go#L87)); `pg_advisory_xact_lock(385962741)` serializes migrators without a table lock ([migrate.go:93](../../migrations/migrate.go#L93)).
2. **`schema_versions` bootstrap.** The table is created if absent, then `checksum` and `applied_at` are added if an older v1 table lacks them ([migrate.go:96-108](../../migrations/migrate.go#L96-L108)). This is what makes a populated F0 v1 or F1.1 v2 database upgradeable without manual DDL.
3. **Existing rows and contiguity.** Read every version and checksum ([migrate.go:110-133](../../migrations/migrate.go#L110-L133)); reject a version above the maximum, an unknown version, or a non-contiguous `row.version != i+1` ([migrate.go:142-148](../../migrations/migrate.go#L142-L148)). A missing checksum on a legacy row is **backfilled in place**, not treated as a mismatch ([migrate.go:149-152](../../migrations/migrate.go#L149-L152)). A present but different checksum is `ErrChecksumMismatch` ([migrate.go:153-155](../../migrations/migrate.go#L153-L155)).
4. **Apply missing versions in order.** Only registry entries not already applied are executed; each successful SQL execution inserts its version and checksum ([migrate.go:159-169](../../migrations/migrate.go#L159-L169)). The whole thing commits atomically ([migrate.go:171](../../migrations/migrate.go#L171)); a failed 003 rolls back the DDL and the version row together.
5. **Compatibility, not just migration.** `CheckCompatibility` requires `count > 0`, `minVer == 1`, `count == maxVer` (contiguous), and `maxVer` inside `3..3` ([migrate.go:174-186](../../migrations/migrate.go#L174-L186)). The API calls it before serving and from `/readyz`; an incompatible schema fails startup with `category="unsupported_schema"` and a low-cardinality `migration_version` field.

**What the tests prove.** `test_fresh_concurrent_migrators` starts two migrators against one empty scratch database, asserts both exit zero, checks exact v3 checksums, and asserts the exact column, constraint, table, and index definitions ([integration.py:323-394](../../tests/integration.py#L323-L394)). `test_legacy_schema_backfill` creates an F0 v1 database, runs the v3 API (it must refuse to start), runs `migrate` twice, asserts the v3 checksums and the unchanged v1 rows, and checks finite backfilled `created_at` ([integration.py:396-433](../../tests/integration.py#L396-L433)). `test_v2_to_v3_upgrade` does the same from an F1.1 v2 database, then starts a disposable API and discovers the pre-existing public groups; the two public rows share the migration timestamp and still paginate deterministically by `id DESC` ([integration.py:435-485](../../tests/integration.py#L435-L485)). `assert_upgrade` is the shared proof: API refusal, two idempotent migrations, exact checksums, preserved rows, finite timestamps, zero invitations, and identical second-run results ([integration.py:487-518](../../tests/integration.py#L487-L518)).

**Operational caveat.** The migration is additive but not zero-downtime across schema versions: v2 rejects v3 at startup, and v3 rejects v1/v2. Operators drain older API instances before applying 003. A failed migration rolls back atomically, but restoring a pre-upgrade backup discards every subsequent invitation, acceptance, revocation, and keyed provision; reconcile access before reopening traffic ([invitations-discovery.md:21-25](../decisions/invitations-discovery.md#L21-L25)).

### 8.3 `conversations.go`: keyed `Create`, `provisionHash`, and `Join`

Read `validateMembers` first: [conversations.go:87-126](../../internal/storage/conversations.go#L87-L126).

- The `client_key` check is first ([conversations.go:88-90](../../internal/storage/conversations.go#L88-L90)). It rejects any key on a non-group, any key outside `^[A-Za-z0-9._-]{1,128}$`, and therefore `""` before the direct-pair lookup.
- The member count, visibility, and admission are checked next ([conversations.go:91-103](../../internal/storage/conversations.go#L91-L103)).
- The member loop ([conversations.go:104-125](../../internal/storage/conversations.go#L104-L125)) validates each typed principal, rejects duplicates by `principal.ID()`, rejects an explicit role on a direct member, and normalizes `""` to `"member"`. The returned `ids` and `roles` are parallel arrays; the validator is the single place where role normalization happens.

`provisionHash` is [conversations.go:128-145](../../internal/storage/conversations.go#L128-L145):

- It builds `[3]string{kind, sub, role}` using the normalized roles.
- It sorts by `kind` then `sub`, not by role. Duplicate principals are already impossible, so the sort is deterministic.
- It marshals `["group-provision-v1","group",visibility,admission,members]` with `json.Marshal`, which is compact UTF-8.
- It returns lowercase hex of the SHA-256 sum.

`Create` is [conversations.go:147-221](../../internal/storage/conversations.go#L147-L221):

1. Validate and, if keyed, require a valid `service:` creator and compute the hash ([conversations.go:148-162](../../internal/storage/conversations.go#L148-L162)). The API's `provision` route is `serviceOnly`, but the storage check is independent: a caller that reaches `Create` directly still cannot key a room as a human or agent.
2. Begin `READ COMMITTED` ([conversations.go:163](../../internal/storage/conversations.go#L163)).
3. Direct path: sort the two IDs, look up `direct_pair`, insert with `ON CONFLICT DO NOTHING`, and on conflict re-look-up in the new snapshot ([conversations.go:169-189](../../internal/storage/conversations.go#L169-L189)). Direct pairs are canonical and unaffected by `client_key`.
4. Keyed group path: the `INSERT ... ON CONFLICT ... DO NOTHING RETURNING id` at [conversations.go:190-194](../../internal/storage/conversations.go#L190-L194); on no row, the fresh `SELECT id, provision_hash` at [conversations.go:195-199](../../internal/storage/conversations.go#L195-L199); on mismatch, `ErrConflict` at [conversations.go:203-204](../../internal/storage/conversations.go#L203-L204); on match, return the original ID and commit at [conversations.go:206](../../internal/storage/conversations.go#L206).
5. Keyless group path: a plain insert that always allocates a new ID ([conversations.go:208-211](../../internal/storage/conversations.go#L208-L211)).
6. Seed members in one `unnest` insert with roles ([conversations.go:215-220](../../internal/storage/conversations.go#L215-L220)). This is the only write after the conversation insert; if it fails, the whole transaction rolls back, including the keyed conversation.

`Join` is [conversations.go:223-251](../../internal/storage/conversations.go#L223-L251):

- It begins `READ COMMITTED` ([conversations.go:224](../../internal/storage/conversations.go#L224)).
- It locks the conversation and reads `kind, admission` ([conversations.go:230-235](../../internal/storage/conversations.go#L230-L235)). `sql.ErrNoRows` becomes `ErrHidden`, so a missing room is `404`.
- It rejects anything that is not `group/open` ([conversations.go:236-238](../../internal/storage/conversations.go#L236-L238)). A `public/managed` or `private/managed` group is therefore `404` on join, even if it is discoverable.
- It inserts membership with `ON CONFLICT DO NOTHING` ([conversations.go:240-243](../../internal/storage/conversations.go#L240-L243)). An existing manager is not downgraded; an existing member is a no-op.
- It closes the caller's pending invitations with the `CASE` at [conversations.go:244-247](../../internal/storage/conversations.go#L244-L247), and commits ([conversations.go:250](../../internal/storage/conversations.go#L250)).

`lockConversationKind` ([conversations.go:353-359](../../internal/storage/conversations.go#L353-L359)) and `memberRole` ([conversations.go:361-366](../../internal/storage/conversations.go#L361-L366)) are separate statements for the same F1.1 reason: after a lock wait, the next statement gets a fresh `READ COMMITTED` snapshot. Invitations reuse this pattern through `lockInvitationGroup`, which calls `lockConversationKind` and then rejects non-groups ([invitations.go:77-86](../../internal/storage/invitations.go#L77-L86)).

### 8.4 `discovery.go`: the query, the cursor codec, and the bounds

Read the constants and shapes first:

- `timestampFormat = "2006-01-02T15:04:05.000000Z"` and `maxCursorTime = 253402300799999999` ([discovery.go:15-18](../../internal/storage/discovery.go#L15-L18)).
- `uuidPattern` and `cursorInteger` ([discovery.go:20-23](../../internal/storage/discovery.go#L20-L23)). `cursorInteger` is `^(0|[1-9][0-9]*)$`, which rejects `+1`, `-1`, leading zeros, and whitespace.
- `PublicConversation` with exactly five fields ([discovery.go:25-31](../../internal/storage/discovery.go#L25-L31)); `DiscoveryPage` with a `next_cursor` that is omitted when empty ([discovery.go:33-36](../../internal/storage/discovery.go#L33-L36)).
- `pageCursor` with `v`, `t`, `id`, and optional `a` ([discovery.go:38-43](../../internal/storage/discovery.go#L38-L43)).

`encodePageCursor` ([discovery.go:45-49](../../internal/storage/discovery.go#L45-L49)):

- `ts.UTC().UnixMicro()` preserves exactly six fractional digits of the PostgreSQL value.
- `strings.ToLower(id)` gives a canonical UUID casing.
- `base64.RawURLEncoding` omits padding, so the cursor is URL-safe without `%3D` noise.
- The admission pointer is included even when it points at `""`, so discovery cursors always have four fields.

`decodePageCursor` ([discovery.go:53-116](../../internal/storage/discovery.go#L53-L116)) is a small parser, not a struct unmarshal, for three reasons: Go's JSON decoder accepts case-insensitive keys, silently keeps the last duplicate, and would accept a number as a float with precision loss. The code:

- returns a zero cursor for `""`;
- rejects length over 256 and CR/LF ([discovery.go:58-60](../../internal/storage/discovery.go#L58-L60));
- uses `RawURLEncoding.Strict()` ([discovery.go:61-64](../../internal/storage/discovery.go#L61-L64));
- uses `decoder.UseNumber()` ([discovery.go:65-66](../../internal/storage/discovery.go#L65-L66));
- walks the object token by token, rejects duplicate keys and non-string/non-number values ([discovery.go:67-96](../../internal/storage/discovery.go#L67-L96));
- requires the exact `}` and `io.EOF` ([discovery.go:91-96](../../internal/storage/discovery.go#L91-L96));
- checks `v == 1`, a UUID `id`, a canonical integer `t`, parses int64, and bounds it to `0..maxCursorTime` ([discovery.go:98-107](../../internal/storage/discovery.go#L98-L107));
- for invitation lists (`admission == nil`), requires exactly three fields; for discovery, requires four and `fields["a"] == *admission` ([discovery.go:108-114](../../internal/storage/discovery.go#L108-L114)).

`Discover` ([discovery.go:118-176](../../internal/storage/discovery.go#L118-L176)):

- validates `admission` is empty/`open`/`managed` and `limit` is 1..100 ([discovery.go:120-122](../../internal/storage/discovery.go#L120-L122));
- decodes the cursor with the admission pointer ([discovery.go:123-126](../../internal/storage/discovery.go#L123-L126));
- selects only the five columns from public groups in the app ([discovery.go:128-129](../../internal/storage/discovery.go#L128-L129));
- orders by `created_at DESC, id DESC` ([discovery.go:130](../../internal/storage/discovery.go#L130));
- chooses one of four query shapes for admission/no-admission and cursor/no-cursor ([discovery.go:133-145](../../internal/storage/discovery.go#L133-L145));
- requests `limit + 1`, appends at most `limit`, and encodes `next_cursor` from the last returned row when the sentinel exists ([discovery.go:154-167](../../internal/storage/discovery.go#L154-L167));
- returns the empty page as `[]`, not `null`, because `empty` initializes the slice ([discovery.go:119](../../internal/storage/discovery.go#L119)).

There is no transaction and no `FOR UPDATE` here. A single `SELECT` is the snapshot; the page is a consistent cut. The absence of locks is deliberate: a directory read must not block a send or a membership change, and a keyset cursor does not need a stable transaction across pages because the cursor is a value boundary in the total order.

### 8.5 `invitations.go`: authority, expiry, and replay

Read the small pieces first:

- TTL constants ([invitations.go:12-16](../../internal/storage/invitations.go#L12-L16)).
- `Invitation` and `InvitationPage` ([invitations.go:18-32](../../internal/storage/invitations.go#L18-L32)).
- `CreateInviteInput` and `Validate` ([invitations.go:34-50](../../internal/storage/invitations.go#L34-L50)): a default of 86,400, a pointer so omitted differs from explicit `0`, and a range check 1..604,800.
- `invitationRecord` and `formatted` ([invitations.go:52-71](../../internal/storage/invitations.go#L52-L71)): the database times are scanned as `time.Time`, then formatted as UTC microseconds; `resolved_at` is omitted when null.
- `invitationColumns` ([invitations.go:73](../../internal/storage/invitations.go#L73)) keeps the select lists consistent.

`lockInvitationGroup` and `authorizeInvitationManager` ([invitations.go:75-103](../../internal/storage/invitations.go#L75-L103)):

- `lockInvitationGroup` calls `lockConversationKind` (the `FOR UPDATE` statement) and rejects non-groups with `ErrHidden`.
- `authorizeInvitationManager` returns immediately for a `service` caller, but only after the group lock. For a human or agent, it reads `memberRole` in a **new statement** and requires `"manager"`; any error or other role becomes `ErrHidden`. This is why a non-manager cannot distinguish a missing room from a room where they lack authority.

`CreateInvitation` is [invitations.go:113-156](../../internal/storage/invitations.go#L113-L156):

1. Validate the actor, conversation UUID, invitee, and TTL ([invitations.go:114-120](../../internal/storage/invitations.go#L114-L120)).
2. Begin `READ COMMITTED` ([invitations.go:121](../../internal/storage/invitations.go#L121)).
3. Authorize and lock ([invitations.go:127-129](../../internal/storage/invitations.go#L127-L129)).
4. Check whether the invitee is already a member; if so, `ErrAlreadyMember` -> `409 already_member` ([invitations.go:130-136](../../internal/storage/invitations.go#L130-L136)). This includes a manager inviting themself.
5. Lazily expire an overdue pending invitation for that invitee, using `statement_timestamp()` ([invitations.go:137-142](../../internal/storage/invitations.go#L137-L142)).
6. Insert a new pending invitation with `created_at=statement_timestamp()`, `expires_at=statement_timestamp()+make_interval(secs => $5)`, and `ON CONFLICT (app, conversation, invitee) WHERE status='pending' DO NOTHING RETURNING ...` ([invitations.go:143-148](../../internal/storage/invitations.go#L143-L148)). No row means a live pending invitation already exists -> `ErrInvitePending` -> `409 invite_pending` ([invitations.go:149-151](../../internal/storage/invitations.go#L149-L151)).
7. Return the formatted invitation and commit ([invitations.go:152-155](../../internal/storage/invitations.go#L152-L155)).

`RevokeInvitation` is [invitations.go:158-205](../../internal/storage/invitations.go#L158-L205):

1. Validate actor and both UUIDs, begin RC ([invitations.go:159-166](../../internal/storage/invitations.go#L159-L166)).
2. Authorize and lock ([invitations.go:168-170](../../internal/storage/invitations.go#L168-L170)).
3. Read `status`, `expires_at <= statement_timestamp() AS overdue`, and `statement_timestamp()` in one post-lock statement ([invitations.go:171-175](../../internal/storage/invitations.go#L171-L175)). A missing or wrong-room invite is `ErrHidden`.
4. Switch on status ([invitations.go:179-204](../../internal/storage/invitations.go#L179-L204)):
   - `accepted` -> `ErrInviteAccepted` ([invitations.go:180-181](../../internal/storage/invitations.go#L180-L181));
   - `revoked`, `declined`, `expired`, `superseded` -> commit `204` ([invitations.go:182-183](../../internal/storage/invitations.go#L182-L183));
   - `pending` -> update to `revoked`, or to `expired` if overdue, with `resolved_at=$4` ([invitations.go:184-201](../../internal/storage/invitations.go#L184-L201)). If `RowsAffected() != 1`, return `ErrHidden`; the conversation lock should make this unreachable, but the check prevents a silent wrong answer if an invariant is broken.
   - anything else -> an internal error ([invitations.go:202-203](../../internal/storage/invitations.go#L202-L203)).

`lockInvitedGroup` is [invitations.go:207-217](../../internal/storage/invitations.go#L207-L217):

```go
SELECT conversation FROM invitations WHERE app=$1 AND id=$2 AND invitee=$3
```

then `lockInvitationGroup`. The first statement is unlocked and binds the invitee. The second statement locks the conversation and checks `kind='group'`. This is the two-step shape that makes the expiry check post-lock without introducing an invitation-first lock order.

`AcceptInvitation` is [invitations.go:219-268](../../internal/storage/invitations.go#L219-L268):

1. Validate actor and invite UUID, begin RC ([invitations.go:220-227](../../internal/storage/invitations.go#L220-L227)).
2. Bind `invitee := actor.ID()`, pre-read the conversation, and lock it ([invitations.go:229-233](../../internal/storage/invitations.go#L229-L233)).
3. Read membership ([invitations.go:234-237](../../internal/storage/invitations.go#L234-L237)).
4. Read the invitation with `resolved_at`, `(expires_at > statement_timestamp()) AS live`, and `statement_timestamp()` ([invitations.go:238-246](../../internal/storage/invitations.go#L238-L246)).
5. If `status == "accepted" && isMember`, return the stored invitation and commit; this is the replay path, and it writes nothing ([invitations.go:247-249](../../internal/storage/invitations.go#L247-L249)).
6. If `status != "pending" || !live`, `ErrHidden` -> `404` ([invitations.go:250-252](../../internal/storage/invitations.go#L250-L252)).
7. If not a member, insert `role='member'` with `ON CONFLICT DO NOTHING` ([invitations.go:254-260](../../internal/storage/invitations.go#L254-L260)).
8. Mark accepted with `resolved_at=$5` and `WHERE ... status='pending' AND expires_at > $5`, returning the row; a missing row is `ErrHidden` ([invitations.go:261-266](../../internal/storage/invitations.go#L261-L266)).
9. Return the formatted invitation and commit ([invitations.go:267](../../internal/storage/invitations.go#L267)).

`DeclineInvitation` is [invitations.go:270-322](../../internal/storage/invitations.go#L270-L322):

- It uses the same pre-read and lock.
- `status == "declined"` returns idempotent `204` regardless of `isMember` (checked before the `accepted && isMember` branch; `invitationMembership` already ran at [invitations.go:285-288](../../internal/storage/invitations.go#L285-L288) to preserve `conversations -> members -> invitations`) ([invitations.go:298-300](../../internal/storage/invitations.go#L298-L300)).
- `status == "accepted" && isMember` is `ErrInviteAccepted` -> `409` ([invitations.go:301-303](../../internal/storage/invitations.go#L301-L303)).
- A non-pending or non-live invitation is `404` ([invitations.go:304-306](../../internal/storage/invitations.go#L304-L306)).
- A live pending invitation is updated to `declined` with the post-lock time; `RowsAffected() != 1` is `404` ([invitations.go:308-320](../../internal/storage/invitations.go#L308-L320)).

`ListRoomInvitations` is [invitations.go:324-365](../../internal/storage/invitations.go#L324-L365):

- It validates actor, conversation UUID, limit, and decodes a three-field cursor (`admission == nil`) ([invitations.go:325-331](../../internal/storage/invitations.go#L325-L331)).
- For a service, the anchor is `conversations c`; for anyone else, the anchor is `members me JOIN conversations c` with `me.principal=$3 AND me.role='manager'` ([invitations.go:333-341](../../internal/storage/invitations.go#L333-L341)). A non-manager therefore produces no anchor row, which `readInvitationPage` turns into `ErrHidden` ([invitations.go:422-424](../../internal/storage/invitations.go#L422-L424)).
- The lateral subquery selects only `status='pending' AND expires_at > statement_timestamp()` ([invitations.go:343-345](../../internal/storage/invitations.go#L343-L345)), orders by `created_at DESC, id DESC`, and applies the keyset bound when a cursor is present ([invitations.go:345-359](../../internal/storage/invitations.go#L345-L359)).
- `LEFT JOIN LATERAL ... ON true` is the anti-enumeration trick: an authorized room with no live invitations still produces one anchor row with NULL invitation columns. `readInvitationPage` skips that row and returns `{"invitations":[]}`; a missing or unauthorized room produces no anchor row and returns `404` ([invitations.go:392-429](../../internal/storage/invitations.go#L392-L429)).

`ListIncomingInvitations` is [invitations.go:367-390](../../internal/storage/invitations.go#L367-L390): it filters `app=$1 AND invitee=$2 AND status='pending' AND expires_at > statement_timestamp()`, orders by `created_at DESC, id DESC`, and applies the same keyset bound. There is no room anchor because the caller's own incoming list is not a room-scoped authorization problem; the app and invitee binding is the whole filter.

`readInvitationPage` is [invitations.go:392-429](../../internal/storage/invitations.go#L392-L429):

- It scans nullable columns because the lateral anchor may be empty.
- It skips the NULL anchor row ([invitations.go:404-407](../../internal/storage/invitations.go#L404-L407)).
- It requests `limit + 1`; when it sees the extra row, it encodes `next_cursor` from the last **returned** row's `created_at` and `id` ([invitations.go:408-412](../../internal/storage/invitations.go#L408-L412)).
- For a room list, no anchor row means hidden; for the incoming list, an empty result is a legitimate `[]` ([invitations.go:422-424](../../internal/storage/invitations.go#L422-L424)).

The list endpoints never write. An overdue pending row is hidden by the `expires_at > statement_timestamp()` predicate but remains physically `pending` until `revoke`, re-invite, or `join` resolves it. The expiry test asserts exactly this: after 1.2 seconds the lists are empty, accept is `404`, the row is still `pending`, and only `revoke` or a fresh invite moves it to `expired` ([integration.py:1604-1624](../../tests/integration.py#L1604-L1624)).

### 8.6 `api.go`: routes, strict bodies, and the error surface

The route table is [api.go:153-166](../../internal/httpapi/api.go#L153-L166):

- `POST /v1/conversations` -> `provision`, `serviceOnly=true` ([api.go:153](../../internal/httpapi/api.go#L153)).
- `GET /v1/discover/conversations` -> `discover`, any kind ([api.go:160](../../internal/httpapi/api.go#L160)).
- `POST /v1/conversations/{id}/invitations` -> `invites:write` ([api.go:161](../../internal/httpapi/api.go#L161)).
- `GET /v1/conversations/{id}/invitations` -> `invites:read` ([api.go:162](../../internal/httpapi/api.go#L162)).
- `POST /v1/conversations/{id}/invitations/{invite_id}/revoke` -> `invites:write` ([api.go:163](../../internal/httpapi/api.go#L163)).
- `GET /v1/invitations` -> `invites:read` ([api.go:164](../../internal/httpapi/api.go#L164)).
- `POST /v1/invitations/{invite_id}/accept` and `/decline` -> `join` ([api.go:165-166](../../internal/httpapi/api.go#L165-L166)).

The outer `Handler` sets `Cache-Control: no-store` before routing ([api.go:168-169](../../internal/httpapi/api.go#L168-L169)), and `authorize` sets it again on every operation ([api.go:222](../../internal/httpapi/api.go#L222)). The outer wrapper also turns unmatched `/v1/*` paths into `404 unavailable` and wrong methods into `405 method_not_allowed` with `no-store` ([api.go:168-215](../../internal/httpapi/api.go#L168-L215)). This is why a canonical redirect or a missing route never produces a cacheable response.

`authorize` is [api.go:218-362](../../internal/httpapi/api.go#L218-L362):

- **401** for a missing/malformed bearer, a nil verifier, or a failed `Verify` ([api.go:224-247](../../internal/httpapi/api.go#L224-L247)).
- **403** when the scope is absent or a `serviceOnly` route sees a non-service principal ([api.go:248-258](../../internal/httpapi/api.go#L248-L258)). A human holding `invites:write` passes this check; a human holding `provision` does not.
- **400** for a malformed `id` or `invite_id` path value ([api.go:259-271](../../internal/httpapi/api.go#L259-L271)). Both are UUID-checked before the handler body runs, so a malformed invite ID is `400`, not `404`.
- **Five-second operation timeout** ([api.go:273-275](../../internal/httpapi/api.go#L273-L275)). Extreme lock contention can surface as `503 storage_unavailable`; the anti-enumeration guarantee is status-level on non-timeout paths, not a timing guarantee.
- **Error mapping** ([api.go:276-360](../../internal/httpapi/api.go#L276-L360)): `ErrInvalid` -> `400`; `ErrConflict` -> `409 key_conflict`; `ErrLastManager` -> `409 last_manager`; `ErrAlreadyMember` -> `409 already_member`; `ErrInvitePending` -> `409 invite_pending`; `ErrInviteAccepted` -> `409 invite_accepted`; `ErrHidden` -> `404 unavailable`; everything else -> `503 storage_unavailable` with a low-cardinality category. `problem` writes only `{"error": code}` ([api.go:364-372](../../internal/httpapi/api.go#L364-L372)); no SQL, table, constraint, subject, key, or cursor enters the error response.

`read` is [api.go:374-398](../../internal/httpapi/api.go#L374-L398):

- It rejects a non-JSON `Content-Type` when the header is present, and rejects multiple `Content-Type` headers ([api.go:378-386](../../internal/httpapi/api.go#L378-L386)).
- It caps the body at 64 KiB, rejects an empty body, and rejects a body that is not one strict JSON value ([api.go:387-396](../../internal/httpapi/api.go#L387-L396)).

`validateStrictJSON` and `validateStrictValue` are [api.go:400-500](../../internal/httpapi/api.go#L400-L500):

- `UseNumber()` preserves the exact token; a float such as `1.0` is not silently converted to an integer ([api.go:404-405](../../internal/httpapi/api.go#L404-L405)).
- Struct fields are matched by exact tag name, so `"Kind"` is not `"kind"` ([api.go:422-447](../../internal/httpapi/api.go#L422-L447)).
- Duplicate keys are rejected ([api.go:441-443](../../internal/httpapi/api.go#L441-L443)); unknown keys are rejected ([api.go:444-447](../../internal/httpapi/api.go#L444-L447)); the closing token and trailing EOF are enforced ([api.go:453-457](../../internal/httpapi/api.go#L453-L457), [api.go:409-411](../../internal/httpapi/api.go#L409-L411)).
- Slices recurse ([api.go:458-472](../../internal/httpapi/api.go#L458-L472)); strings reject `null` and non-strings ([api.go:473-481](../../internal/httpapi/api.go#L473-L481)); pointers recurse into their element, which is how `ttl_seconds: null` is rejected ([api.go:482-483](../../internal/httpapi/api.go#L482-L483)); integers must be canonical decimal tokens and must fit the declared bit width ([api.go:484-496](../../internal/httpapi/api.go#L484-L496)).

`requireEmptyBody` is [api.go:506-517](../../internal/httpapi/api.go#L506-L517): a positive `Content-Length` fails immediately, and unknown/chunked lengths are bounded by a zero-byte `MaxBytesReader`, so any payload byte fails. It is used by `revoke`, `accept`, and `decline`. The test sends `"{}"` and a single space and gets `400` for all three ([integration.py:1492-1498](../../tests/integration.py#L1492-L1498)).

`parseListQuery` is [api.go:663-701](../../internal/httpapi/api.go#L663-L701):

- It rejects duplicate or unknown query parameters ([api.go:673-698](../../internal/httpapi/api.go#L673-L698)).
- `limit` defaults to 50 and is 1..100 ([api.go:672-682](../../internal/httpapi/api.go#L672-L682)).
- `cursor` is optional and 1..256 characters ([api.go:683-687](../../internal/httpapi/api.go#L683-L687)).
- `admission` is accepted only when `allowAdmission` is true, and only `open` or `managed` ([api.go:688-695](../../internal/httpapi/api.go#L688-L695)). Discovery passes `true`; invitation lists pass `false`, so `?admission=open` on an invitation list is `400`.

The handlers are thin by design:

- `create` reads and validates the body, calls `Store.Create`, and returns `{"id": id}` with `200` ([api.go:519-536](../../internal/httpapi/api.go#L519-L536)).
- `discover` parses the list query, calls `Store.Discover`, and returns the page with `[]` if needed ([api.go:703-720](../../internal/httpapi/api.go#L703-L720)).
- `createInvitation` reads and validates the strict `{kind, sub, ttl_seconds?}` body, then calls `Store.CreateInvitation` ([api.go:722-739](../../internal/httpapi/api.go#L722-L739)).
- `listRoomInvitations` and `listInvitations` parse a `limit`/`cursor` list query (without `admission`) and return `{"invitations":[]}` for an empty page ([api.go:741-758](../../internal/httpapi/api.go#L741-L758), [api.go:774-791](../../internal/httpapi/api.go#L774-L791)).
- `revokeInvitation` requires an empty body and calls `Store.RevokeInvitation` with both path UUIDs ([api.go:760-772](../../internal/httpapi/api.go#L760-L772)).
- `acceptInvitation` and `declineInvitation` require an empty body and pass only `invite_id`; the invitee is derived from the credential inside storage ([api.go:793-820](../../internal/httpapi/api.go#L793-L820)).

### 8.7 `sdk/python/messaging.py`: no redirects, no implicit retries

The reference client is deliberately small: [messaging.py:20-39](../../sdk/python/messaging.py#L20-L39).

- `NoRedirect.redirect_request` returns `None`, so a `301` becomes an `HTTPError` rather than a silent follow ([messaging.py:15-17](../../sdk/python/messaging.py#L15-L17), [messaging.py:24](../../sdk/python/messaging.py#L24)).
- `request` sets `Authorization` and `Content-Type: application/json`, encodes the body, uses a 10-second timeout, returns `None` on `204`, and converts an HTTP error body into `MessagingError(status, code)` ([messaging.py:26-39](../../sdk/python/messaging.py#L26-L39)). Network exceptions are not wrapped, so callers can distinguish "uncertain" from "server said no."
- `provision` includes `client_key` only when it is **not `None`** ([messaging.py:41-49](../../sdk/python/messaging.py#L41-L49)). `None` omits the field and preserves keyless behavior; an explicit `""` is sent so the server rejects it. The SDK test asserts both the omitted key and the empty key ([test_sdk.py:111-132](../../tests/test_sdk.py#L111-L132)).
- `discover` always sends `limit`, and sends `cursor`/`admission` only when they are not `None`; `urlencode` encodes the opaque cursor ([messaging.py:51-57](../../sdk/python/messaging.py#L51-L57)).
- `create_invitation` uses the same `is not None` guard for `ttl_seconds` ([messaging.py:72-78](../../sdk/python/messaging.py#L72-L78)). An explicit `0` is transmitted and rejected; `None` uses the server default.
- `revoke_invitation` quotes both the room ID and the invite ID with `quote(..., safe="")`, so a slash or space cannot escape the path segment ([messaging.py:86-90](../../sdk/python/messaging.py#L86-L90)).
- `accept_invitation` and `decline_invitation` quote the invite ID and send no body ([messaging.py:98-106](../../sdk/python/messaging.py#L98-L106)).
- `path` quotes the room ID ([messaging.py:108-110](../../sdk/python/messaging.py#L108-L110)); `send` and `history` are thin wrappers ([messaging.py:112-117](../../sdk/python/messaging.py#L112-L117)).

The SDK does not retry a keyed create, an accept, a decline, or a revoke. That is the correct default. A keyed create is only safe to retry with the **same** key and payload; an accept is not safely retryable after an uncertain response because the invitee may have left in between; a revoke is idempotent only for terminal states and returns `409` for accepted. The caller must persist the key and payload before sending, and must decide what an uncertain `accept` means for its own state machine ([protocol.md:13](../contracts/protocol.md#L13), [protocol.md:71](../contracts/protocol.md#L71)).

### 8.8 `tests/integration.py`: how the claims are falsified

The suite is not a happy-path suite. Read the harness before the tests:

- **Disposable-lab guard.** `disposable_compose()` refuses to run unless the Compose project matches `msg-f0-<hex>`, the sentinel file exists, and the token matches the project ([integration.py:26-55](../../tests/integration.py#L26-L55)). This is why the suite can create triggers, policies, and scratch databases without touching a shared instance.
- **Lock gate.** `transaction_gate(lock_sql)` opens a psql transaction that executes the supplied lock statement (advisory lock, `LOCK TABLE`, or `SELECT ... FOR UPDATE`) and prints its backend PID ([integration.py:637-660](../../tests/integration.py#L637-L660)); `advisory_gate` wraps it with `pg_advisory_xact_lock(19480, 1)` ([integration.py:662-663](../../tests/integration.py#L662-L663)).
- **Blocker observation.** `waiting_backend` polls `pg_stat_activity` for an active `messaging` backend whose `pg_blocking_pids(pid)` contains the expected blocker and whose predicate matches ([integration.py:665-681](../../tests/integration.py#L665-L681)). It also checks that only one backend matches and that the request is still pending. `wait_at_gate` adds `wait_event='advisory' AND backend_xmin IS NOT NULL` to prove the first HTTP backend has an active snapshot ([integration.py:683-687](../../tests/integration.py#L683-L687)).
- **Ordered writes.** `write_gate` installs a `BEFORE INSERT/DELETE/UPDATE` trigger that takes the advisory gate; `ordered_writes` pauses the first request inside its write statement, after its conversation lock, and submits the second once the first is provably at the gate ([integration.py:689-715](../../tests/integration.py#L689-L715)). `ordered_requests` releases the gate before waiting for results, including on failure ([integration.py:717-734](../../tests/integration.py#L717-L734)).
- **HTTP-level actor.** `response` keeps the raw status and JSON so race assertions can distinguish `204`, `404`, and `409` without the SDK unwrapping success ([integration.py:632-635](../../tests/integration.py#L632-L635)).

Then read the claims in groups:

- **Act I.** `test_keyed_provision_replay_and_conflicts` mutates membership between retries and asserts the original ID ([integration.py:1103-1128](../../tests/integration.py#L1103-L1128)). `test_provision_key_namespaces_and_input_validation` proves the creator/app namespace, the direct-key rejection before pair lookup, and keyless fresh allocation ([integration.py:1130-1166](../../tests/integration.py#L1130-L1166)). `keyed_race` gates the first seed insert and makes the second wait on the conversation insert's unique index ([integration.py:1168-1183](../../tests/integration.py#L1168-L1183)). The identical/conflicting and rollback tests assert one stored row, zero orphans, and the expected outcomes: `200` + `200` for an identical retry, `200` + `409` for a conflict, and `503` + `200` for a rolled-back first seed ([integration.py:1185-1211](../../tests/integration.py#L1185-L1211)). `test_uncertain_keyed_provision_retry` discards the first response and recovers the committed ID ([integration.py:1213-1229](../../tests/integration.py#L1213-L1229)).
- **Act II.** `test_discovery_visibility_filters_and_access` checks the exact five-field shape, app isolation, admission filters, cursor mismatch, scope denial, and the `public/managed` versus `public/open` access difference ([integration.py:1231-1277](../../tests/integration.py#L1231-L1277)). `test_discovery_keyset_ties_and_microseconds` checks equal timestamps, reverse-UUID ties, and 1-microsecond separation with `limit=1` ([integration.py:1279-1303](../../tests/integration.py#L1279-L1303)). `test_invalid_discovery_queries_do_not_reach_storage` checks malformed cursors and query parameters, and asserts the storage-error counter does not move ([integration.py:1305-1335](../../tests/integration.py#L1305-L1335)).
- **Act III/IV.** `test_manager_and_service_invitation_lifecycle` covers the shape, lists, accept/replay, service non-membership, and `404` for non-managers ([integration.py:1378-1407](../../tests/integration.py#L1378-L1407)). `test_invitation_scope_and_authority_denials` covers scope `403`, ordinary-member/outsider `404`, direct/missing/cross-app `404`, and cross-room revoke `404` ([integration.py:1409-1447](../../tests/integration.py#L1409-L1447)). `test_invitation_cross_app_colliding_ids` proves app-scoped IDs and invitations do not leak across apps ([integration.py:1449-1478](../../tests/integration.py#L1449-L1478)). `test_invitation_strict_json_and_empty_bodies` covers `ttl_seconds` `1.0`, `1e0`, `0`, `604801`, `null`, duplicate/case/unknown keys, and non-empty revoke/accept/decline bodies ([integration.py:1480-1498](../../tests/integration.py#L1480-L1498)). `test_invitation_typed_and_dot_subjects` covers human/agent/service and `.`/`..` invitees ([integration.py:1500-1515](../../tests/integration.py#L1500-L1515)). `test_invitation_decline_revoke_and_reinvite` covers `409 already_member`, `409 invite_pending`, idempotent decline/revoke, remove-absent not cancelling a pending invite, and re-invite ([integration.py:1517-1540](../../tests/integration.py#L1517-L1540)). `test_accepted_invitation_replay_after_role_change_leave_and_rejoin` covers `409 invite_accepted`, manager preservation, `404` while absent, and `200` with an unchanged `xmin` after independent rejoin ([integration.py:1542-1567](../../tests/integration.py#L1542-L1567)). `test_open_join_closes_live_and_overdue_invitations` covers `superseded`/`expired`, the post-removal `404`, and list pagination ([integration.py:1569-1602](../../tests/integration.py#L1569-L1602)). `test_invitation_expiry_and_lazy_resolution` covers hidden overdue rows, `accept` `404`, lazy `expired`, and a fresh pending invitation ([integration.py:1604-1624](../../tests/integration.py#L1604-L1624)).
- **Barriers.** `test_accept_and_revoke_orderings` runs both orders and asserts `409 invite_accepted` or `404` with no partial membership ([integration.py:1626-1648](../../tests/integration.py#L1626-L1648)). `test_concurrent_accept_replays_same_invitation` runs two accepts and asserts identical `200` responses and one member ([integration.py:1650-1661](../../tests/integration.py#L1650-L1661)). `test_invitation_authority_loss_orderings` runs all eight manager create/revoke versus remove/demote pairings with a second manager present ([integration.py:1663-1712](../../tests/integration.py#L1663-L1712)). `test_accept_and_remove_invitee_orderings` covers accept/remove in both orders ([integration.py:1714-1741](../../tests/integration.py#L1714-L1741)). `test_accept_waits_past_expiry_and_strict_microsecond_boundary` is the two-layer expiry proof: the queued accept is blocked while live, released after expiry, gets `404` with no membership, and the rolled-back `-1/0/+1` probe returns `accepted`/`rejected_23514`/`rejected_23514` ([integration.py:1743-1799](../../tests/integration.py#L1743-L1799)).
- **Migrations.** `test_fresh_concurrent_migrators`, `test_legacy_schema_backfill`, and `test_v2_to_v3_upgrade` are described in §8.2 ([integration.py:323-394](../../tests/integration.py#L323-L394), [integration.py:396-433](../../tests/integration.py#L396-L433), [integration.py:435-485](../../tests/integration.py#L435-L485)).

## 9. Hands-on local fault drills

These drills run against the disposable local Compose stack. They are designed to be safe: the development volume is branch-scoped, and the destructive SQL probes are wrapped in transactions that roll back. Do **not** run `tests/integration.py` against a shared or production database; it is written for the sentinel-guarded disposable verifier. Do not paste real tokens, invitation IDs, or cursors into shared logs.

### 9.0 Common setup

From the repository root:

```bash
make up
make smoke

export PROJECT="$(make -s project)"
export PORT="$(docker compose --env-file .local/dev.env -p "$PROJECT" port api 8090 | awk -F: '{print $NF}')"
export MESSAGING_PORT="$PORT"
export BASE="http://127.0.0.1:$PORT"
```

`make up` builds the API image, starts PostgreSQL, runs the `migrate` service, and starts the API; `make smoke` waits for `/readyz` and performs one send/history round trip. The Compose port and API environment are defined at [compose.yaml:34-48](../../compose.yaml#L34-L48); the Make targets at [Makefile:18-27](../../Makefile#L18-L27). The Python helpers in [smoke.py:31-41](../../scripts/smoke.py#L31-L41) mint tokens with `.local/devissuer` and point the SDK at `BASE`.

A quick token sanity check:

```bash
.local/devissuer token .local/issuer human alice "join leave send history discover invites:read invites:write"
```

The first argument after the issuer directory is the principal kind, then the subject, then the exact space-separated scopes.

### 9.1 Drill 1 — keyed provisioning: drift immunity versus conflict

This drill creates a keyed group, mutates its membership, retries with reordered members, and then changes the visibility. The first retry must return the original ID; the changed visibility must return `409 key_conflict`.

```bash
python3 - <<'PY'
import sys
import uuid
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import MessagingError

provisioner = client("service", "drill-keyed", "provision")
management = client("service", "drill-keyed-management", "members:write")
alice = client("human", "drill-keyed-a", "leave")
key = "drill-" + uuid.uuid4().hex
seed = [
    {"kind": "human", "sub": "drill-keyed-a"},
    {"kind": "human", "sub": "drill-keyed-b", "role": "manager"},
]

room = provisioner.provision("group", seed, admission="open", client_key=key)
print("created", room)

# Mutate current membership after creation. The retry must not read this state.
alice.leave(room)
management.set_member_role(room, kind="human", sub="drill-keyed-b", role="manager")

reordered = [dict(seed[1]), dict(seed[0], role="member")]
again = provisioner.provision("group", reordered, admission="open", client_key=key)
print("reordered retry same id", again == room, again)

try:
    provisioner.provision("group", seed, visibility="public", admission="open", client_key=key)
except MessagingError as error:
    print("changed visibility", error.status, error.code)
PY
```

Expected output includes:

```text
reordered retry same id True <the original UUID>
changed visibility 409 key_conflict
```

Read the result as I1/I2: the retry is matched against the **creation request**, not against the current member rows. The member order and the omitted-versus-explicit `"member"` role are normalized away; the visibility change is a real conflict. If you then query `members`, you will see the mutated state (Alice gone, Bob still manager), not the seed state. That is intentional.

### 9.2 Drill 2 — discovery structure, pagination, and the public/managed denial

This drill creates public/open, public/managed, private, and direct rooms, pages with `limit=1`, tampers with the cursor's admission filter, and verifies that a discoverable managed group still denies history and join.

```bash
python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import MessagingError

provisioner = client("service", "drill-discovery", "provision")
reader = client("human", "drill-reader", "discover join history send")
member = client("human", "drill-seed", "send history")
seeds = [{"kind": "human", "sub": "drill-seed"}, {"kind": "agent", "sub": "drill-seed"}]

open_rooms = [provisioner.provision("group", seeds, "public", "open") for _ in range(2)]
managed = provisioner.provision("group", seeds, "public", "managed")
private = provisioner.provision("group", seeds, "private", "open")
direct = provisioner.provision("direct", seeds)
member.send(open_rooms[0], "drill-open", "visible only after join")
member.send(managed, "drill-managed", "never returned by discovery")

first = reader.discover(limit=1, admission="open")
print("first page", first)
cursor = first["next_cursor"]
second = reader.discover(limit=1, cursor=cursor, admission="open")
print("second page", second)
managed_first = reader.discover(limit=1, admission="managed")
print("managed first page", managed_first)
print("item shape", sorted(first["conversations"][0]))

try:
    reader.discover(limit=1, cursor=cursor, admission="managed")
except MessagingError as error:
    print("tampered admission", error.status, error.code)


def all_public(admission=None):
    found, cursor = [], None
    while True:
        page = reader.discover(limit=100, cursor=cursor, admission=admission)
        found += [item["id"] for item in page["conversations"]]
        cursor = page.get("next_cursor")
        if not cursor:
            return found


listed = all_public()
print("private listed", private in listed, "direct listed", direct in listed)
print("managed listed", managed in all_public("managed"))

for room, label in ((managed, "managed"), (direct, "direct")):
    try:
        reader.join(room)
        print(label, "join unexpectedly succeeded")
    except MessagingError as error:
        print(label, "join", error.status, error.code)

# private/open is joinable by ID even though it is not discoverable.
print("private open join", reader.join(private))

try:
    reader.history(managed)
except MessagingError as error:
    print("managed history", error.status, error.code)

try:
    reader.history(open_rooms[0])
except MessagingError as error:
    print("open history before join", error.status, error.code)

reader.join(open_rooms[0])
print("open history after join", reader.history(open_rooms[0]))
PY
```

Expected key lines:

```text
tampered admission 400 invalid_request
private listed False direct listed False
managed listed True
managed join 404 unavailable
private open join None
managed history 404 unavailable
open history before join 404 unavailable
open history after join [{'seq': 1, ...}]
```

Other public groups from earlier drills may appear in the dev app; that is fine. The contract points are the exact five-field key set (printed by `item shape`), the absence of private/direct rooms from discovery, the `400` on a cursor from a different admission filter, the `404` on a managed room even though it is listed, and the `private/open` room that is joinable by ID but never listed. The `managed first page` should contain only items whose `admission` is `managed`; it is a separate `limit=1` page from the open traversal.

### 9.3 Drill 3 — expiry, accepted revoke, and open-join supersession

This drill runs the full lifecycle with a real one-second TTL, then checks the three terminal behaviours that are easy to get wrong: overdue revoke becomes `expired`, revoking an accepted invitation is `409`, and an open join supersedes a pending invitation.

```bash
python3 - <<'PY'
import sys
import time
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import MessagingError

provisioner = client("service", "drill-invite", "provision")
manager = client("human", "drill-manager", "invites:read invites:write")
bob = client("human", "drill-invitee", "join leave invites:read")
carol = client("human", "drill-carol", "join leave")

room = provisioner.provision("group", [
    {"kind": "human", "sub": "drill-manager", "role": "manager"},
], admission="managed")
pending = manager.create_invitation(room, kind="human", sub="drill-invitee", ttl_seconds=1)
print("pending", pending["id"], pending["status"], pending["expires_at"])

time.sleep(1.2)
print("incoming after expiry", bob.list_invitations())
try:
    bob.accept_invitation(pending["id"])
except MessagingError as error:
    print("accept after expiry", error.status, error.code)

manager.revoke_invitation(room, pending["id"])
print("revoke overdue returned 204; the row is now expired")

fresh = manager.create_invitation(room, kind="human", sub="drill-invitee")
accepted = bob.accept_invitation(fresh["id"])
print("accepted", accepted["status"], accepted["conversation_id"])
try:
    manager.revoke_invitation(room, fresh["id"])
except MessagingError as error:
    print("revoke accepted", error.status, error.code)
try:
    bob.decline_invitation(fresh["id"])
except MessagingError as error:
    print("decline accepted while member", error.status, error.code)

open_room = provisioner.provision("group", [
    {"kind": "human", "sub": "drill-manager", "role": "manager"},
], admission="open")
open_invite = manager.create_invitation(open_room, kind="human", sub="drill-carol")
carol.join(open_room)
print("open join returned 204")
try:
    carol.accept_invitation(open_invite["id"])
except MessagingError as error:
    print("accept after open join", error.status, error.code)
carol.leave(open_room)
try:
    carol.accept_invitation(open_invite["id"])
except MessagingError as error:
    print("accept after leave", error.status, error.code)
print("INVITEES human:drill-invitee human:drill-carol")
PY
```

Then inspect the statuses directly, because the API lists only live pending rows:

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c "
    SELECT invitee, status, resolved_at IS NOT NULL AS resolved
    FROM invitations
    WHERE app='demo' AND invitee IN ('human:drill-invitee','human:drill-carol')
    ORDER BY invitee, created_at;"
```

Expected rows:

```text
 human:drill-carol    | superseded | t
 human:drill-invitee  | expired    | t
 human:drill-invitee  | accepted   | t
```

The first invite is `expired` because `revoke` observed it overdue; the second is `accepted`; Carol's is `superseded` because she joined the open group before accepting. Carol's later leave does not reopen the invitation. If you want to see the wrong-room protection, create a second room and pass the first room's ID with the second room's invite ID; it will return `404 unavailable`, not a partial success.

### 9.4 Drill 4 — inspect the real PostgreSQL barriers and the microsecond probe

**Part A — run the disposable verifier.** `make verify` allocates a fresh `msg-f0-<hex>` Compose project, sentinel file, volume, and port; it refuses to use a shared database by construction ([verify.sh:5-37](../../scripts/verify.sh#L5-L37), [integration.py:26-55](../../tests/integration.py#L26-L55)). Run:

```bash
set -o pipefail
make verify 2>&1 | tee /tmp/f12-verify.log
grep -E "test_(accept_and_revoke_orderings|concurrent_accept_replays|accept_waits_past_expiry|concurrent_keyed_provision|discovery_keyset)" /tmp/f12-verify.log
```

The output should name the tests and end with `OK` plus the teardown. Read the four barrier helpers alongside the output:

- `waiting_backend` proves **queuing**, not slowness: it queries `pg_stat_activity` for an active `messaging` backend in `wait_event_type='Lock'` whose `pg_blocking_pids(pid)` contains the expected blocker PID ([integration.py:665-681](../../tests/integration.py#L665-L681)). `pg_blocking_pids` returns the actual lock blockers, so a match is direct evidence that the second request is waiting on the first, not merely running slowly.
- `write_gate` installs a trigger that takes an advisory lock inside the first request's write statement, after its conversation lock; `ordered_requests` then submits the second request and waits until it is blocked by the first backend ([integration.py:689-734](../../tests/integration.py#L689-L734)).
- In `test_accept_waits_past_expiry_and_strict_microsecond_boundary`, `transaction_gate` holds `conversations ... FOR UPDATE`; the accept is queued; the test queries `a.query_start < i.expires_at AND clock_timestamp() < i.expires_at` to prove the accept was already blocked while the invitation was live, then sleeps until after expiry and releases ([integration.py:1743-1765](../../tests/integration.py#L1743-L1765)). The expected result is `404`, no membership, and a still-`pending` invitation.
- The `23514` probe is the second layer: it updates a real invitation to `resolved_at = expires_at + d * interval '1 microsecond'` for `d = -1, 0, 1`, catches `check_violation`, and rolls back ([integration.py:1768-1799](../../tests/integration.py#L1768-L1799)).

**Part B — reproduce the microsecond probe manually.** Use a disposable **pending** invitation in the dev stack. If you are continuing from Drill 3, create a fresh one with a long TTL, for example `manager.create_invitation(room, kind="human", sub="drill-probe", ttl_seconds=600)`, and use its ID. Replace `<INVITE_ID>` with that ID, and run the whole block in one psql session. The `ROLLBACK` is mandatory:

```sql
BEGIN;
CREATE TEMP TABLE _boundary_probe(delta int, outcome text) ON COMMIT DROP;
DO $$
DECLARE
    d int;
    res text;
BEGIN
    FOREACH d IN ARRAY ARRAY[-1, 0, 1] LOOP
        BEGIN
            UPDATE invitations
            SET status = 'accepted',
                resolved_at = expires_at + d * interval '1 microsecond'
            WHERE app = 'demo' AND id = '<INVITE_ID>';
            res := 'accepted';
            RAISE EXCEPTION 'rollback_subtx';
        EXCEPTION
            WHEN check_violation THEN
                res := 'rejected_23514';
            WHEN raise_exception THEN
                NULL;
        END;
        INSERT INTO _boundary_probe VALUES (d, res);
    END LOOP;
END $$;
SELECT delta, outcome FROM _boundary_probe ORDER BY delta;
ROLLBACK;
```

Expected:

```text
 -1 | accepted
  0 | rejected_23514
  1 | rejected_23514
```

`23514` is `check_violation`. The `0` case is rejected because the constraint is strict: `expires_at > resolved_at`, not `>=`. The `-1µs` case is accepted inside the subtransaction and then rolled back by the raised exception, so the invitation is unchanged. Never run this probe against a shared or production database, and never omit the `ROLLBACK`.

**Part C — optional manual accept barrier.** If you want to watch `pg_blocking_pids` yourself, create a pending invitation with a 4-second TTL, open a psql transaction that holds `SELECT id FROM conversations WHERE app='demo' AND id='<ROOM>' FOR UPDATE`, submit the accept from a second Python process, and query:

```sql
SELECT pid, state, wait_event_type, wait_event, left(query, 80) AS query
FROM pg_stat_activity
WHERE datname = 'messaging' AND wait_event_type = 'Lock';

SELECT pid, pg_blocking_pids(pid) AS blockers
FROM pg_stat_activity
WHERE datname = 'messaging' AND cardinality(pg_blocking_pids(pid)) > 0;
```

The accept backend should be `active`, waiting on `Lock`, with the psql backend in `pg_blocking_pids`. Release the psql transaction after `expires_at`; the accept should return `404 unavailable` and write no membership. This is the manual version of the test; `make verify` remains the reproducible, isolated version.

## 10. Supervisor walkthrough Q&A

These are the questions a careful reviewer is most likely to ask during the F1.2 walkthrough. Answer in the order: invariant, mechanism, evidence, disproof.

### Q1. Why not use a separate idempotency table? Isn't that cleaner than putting provisioning columns on `conversations`?

**Model answer.** A separate table can be correct, but only if the room and its key commit in the same transaction and the conflict path is written as carefully as the inline path. The inline design removes the failure mode instead of managing it: the conversation row **is** the key row, so there is no second write to lose, no mapping to orphan, and no "reserved but not created" state. The partial unique index `(app, provision_creator, client_key) WHERE client_key IS NOT NULL` is the single arbiter. If the insert returns an ID, this transaction owns the room and seeds it in the same transaction; if it returns no row, this transaction created nothing and must read the winner's row and hash. The `CHECK` makes a half-written keyed row impossible. The cost is three nullable provisioning columns on `conversations` (plus the `created_at` column that discovery needs); the benefit is that Act I has one durable decision.

**Disproof.** Commit a room without its key mapping, or reserve a key without a room, and see whether a retry can produce an orphan or a false conflict. The inline test injects a seed failure into the first transaction and asserts the second transaction creates one clean room with zero rows from the failed seed ([integration.py:1198-1211](../../tests/integration.py#L1198-L1211)).

### Q2. Why does the retry not read current members? What if the room changed after creation?

**Model answer.** The key identifies the **creation request**, not the room's current state. The fingerprint is computed from the request's normalized members, visibility, admission, and roles; it is stored on the conversation row. On an identical retry, `Create` reads only `id` and `provision_hash`, compares, and returns the original ID. It never reads `members`. That is what makes the retry immune to later joins, leaves, promotions, and demotions: those are legitimate post-creation changes and must not turn a safe retry into a conflict. A changed role or member in the **request** is still a conflict because the fingerprint changes. Member order and omitted-versus-explicit `"member"` are normalized before hashing, so they are not changes.

**Disproof.** Mutate the room after creation, then retry the original body and a reordered body; both must return the original ID. The test does exactly that, including a leave and a manager promotion ([integration.py:1103-1128](../../tests/integration.py#L1103-L1128)).

### Q3. Why does a public directory list a managed group that still rejects `join`? Isn't that misleading?

**Model answer.** Discovery and admission are independent policies. `visibility=public` means "this room consents to being listed"; `admission=managed` means "entry requires an invitation." A directory is useful precisely because it can show rooms that are not open to casual entry. The response exposes only structure `{id, kind, visibility, admission, created_at}`; it does not expose history, `last_seq`, members, or counts. A caller who sees a `public/managed` room knows to request an invitation; a caller who sees `public/open` may join. The test discovers the managed room and then gets `404` for `history`, `send`, and `join`, while the open room becomes readable only after `join` ([integration.py:1272-1277](../../tests/integration.py#L1272-L1277)).

**Disproof.** Make a `public/managed` room joinable, or make discovery return history, and the independence claim is false. The exact-key assertion also fails if `last_seq` or a member count is added ([integration.py:1254-1257](../../tests/integration.py#L1254-L1257)).

### Q4. Why a keyset cursor with microseconds and a UUID tie-break instead of an offset or a simple timestamp?

**Model answer.** An offset is not stable under concurrent inserts and deletes, and it requires a count or a scan. A timestamp alone is not total: migration 003 backfills existing rooms with the migration transaction's `now()`, so many rows can share the same `created_at`. The total order is `(created_at DESC, id DESC)`. The cursor stores `ts.UTC().UnixMicro()`, which matches PostgreSQL's microsecond resolution, and the UUID. The next page uses the strict tuple bound `(created_at, id) < (cursor_time, cursor_id)`, so equal timestamps are still ordered deterministically by UUID and no row is skipped or repeated. The test writes four equal timestamps and a 1-microsecond sequence, and pages with `limit=1` to prove both ([integration.py:1279-1303](../../tests/integration.py#L1279-L1303)).

**Disproof.** Use a second-resolution cursor on rows created in the same second; you will skip or duplicate. Remove the UUID tie-break from the `ORDER BY` and page the backfilled rows; the order becomes undefined. Add an offset and insert a row between pages; the page boundary shifts.

### Q5. Why is `now()` wrong for expiry, and why is the invitation read before the lock?

**Model answer.** `now()` is `transaction_timestamp()`, fixed at `BEGIN`. An accept can begin, then wait seconds on `conversations ... FOR UPDATE`; `now()` would still be the pre-wait time and would admit an invitation that expired during the wait. The code checks expiry in a **new statement after** the lock, using `statement_timestamp()`, which is the start of that later statement. The invitation pre-read is unlocked because it only needs the immutable conversation ID, and it binds `(app, invite_id, invitee)` so a caller who does not own the invitation never takes a room lock. The first lock is always the conversation, preserving `conversations -> members -> invitations` and avoiding an invitation-first deadlock. The test queues an accept behind a conversation lock, waits until after `expires_at`, releases, and gets `404` with zero membership ([integration.py:1743-1767](../../tests/integration.py#L1743-L1767)).

**Disproof.** Replace the post-lock check with `now()` or a client-supplied timestamp; the queued accept returns `200` and inserts a member. Run the `-1/0/+1` constraint probe; if `0` is accepted, the schema's strict `>` is wrong.

### Q6. Why does revoking an accepted invitation return `409` instead of `204`? And why is revoke nested under the conversation?

**Model answer.** `204` would falsely signal that access was removed. Acceptance is terminal; if the invitee is still present, a membership row exists, and revocation is not removal. Even if the invitee later left, the invitation remains `accepted`, so revoking it is still not the operation that removes current access. The truthful response is `409 invite_accepted`, which tells the caller to use `members/remove` with `members:write`. The nesting is confused-deputy protection for app-scoped services: an `invites:write` service can act on any group in its app, so the route forces it to name the conversation, and the storage query binds `(app, conversation, id)`. An invitation from room B cannot be revoked through room A. The test asserts the `409` after acceptance and the `404` for a cross-room revoke ([integration.py:1443-1447](../../tests/integration.py#L1443-L1447), [integration.py:1547-1550](../../tests/integration.py#L1547-L1550)).

**Disproof.** Return `204` for an accepted invitation whose invitee is still a member; if the caller then assumes access is gone, the response lied. Revoke an invitation through a different room path; if it succeeds, the nesting or the storage binding is missing.

### Q7. Why does an open join supersede a pending invitation, but removing an absent invitee does not cancel one?

**Model answer.** Joining an open group is an admission event. If the invitee later leaves or is removed, a still-pending invitation would be a second admission path that survived the first; the invitation is therefore consumed as `superseded` (or `expired` if already overdue) in the same transaction as the membership insert. Removing an absent invitee, by contrast, is an idempotent membership no-op: the target is not in the room, so there is nothing to remove, and the operation says nothing about whether an unaccepted invitation should be cancelled. Cancelling an invitation is the explicit `revoke` operation. The test joins both a live and an overdue invitation, observes `superseded`/`expired`, then removes the member and confirms accept is `404`; it also removes an absent invitee and confirms the pending invitation survives and can be accepted ([integration.py:1537-1540](../../tests/integration.py#L1537-L1540), [integration.py:1569-1585](../../tests/integration.py#L1569-L1585)).

**Disproof.** Join an open group, leave, and accept the old invitation; if it re-admits, join did not consume it. Remove an absent invitee and see whether the invitation disappears; it must not.

### Q8. What exactly does accepted-invitation replay promise, and what could falsify it?

**Model answer.** Replay is a membership observation, not an admission. If the invitation is `accepted` and the invitee is currently in `members`, accept returns `200` with the stored invitation and performs no writes. A promoted manager stays a manager. If the invitee is absent after a leave or removal, replay returns `404` and never re-admits. If the invitee independently rejoins through an open join or a fresh invitation, replay returns `200` again because the invitee is now a member, but it still writes nothing: the `members` row's `xmin` is unchanged. Decline mirrors this: `409 invite_accepted` while the invitee is a member, `404` while absent. The test covers promotion, leave, independent rejoin, and the unchanged `xmin` ([integration.py:1542-1567](../../tests/integration.py#L1542-L1567)).

**Disproof.** Replay an accepted invitation after promoting the invitee; if the role becomes `member`, replay is mutating membership. Replay while absent; if it returns `200` or inserts a member, it is re-admitting. Compare `members.xmin` before and after an independent-rejoin replay; if it changes, an `UPDATE` slipped in even though the role looked the same.

## 11. What this chapter does not claim

This is a teaching chapter for F1.2, not a claim that the messaging engine is finished. The following are deliberately outside this scope:

- **Invitation delivery and notification.** F1.2 provides pull-based lists (`GET /v1/invitations`), not push or email. An invitee learns about an invitation by polling or by an out-of-band channel. Bulk invitation, invitation-scoped messages, and automatic manager promotion are also deferred ([invitations-discovery.md:23](../decisions/invitations-discovery.md#L23)).
- **Peer member-manager powers.** A current manager can create and revoke invitations in F1.2, but peer removal and role assignment still require a `service` with `members:write`. The manager role remains protected by F1.1's last-manager rule.
- **Discovery as search or ranking.** Discovery is one app-local page ordered by creation time. It has no text search, no relevance ranking, no member-count sorting, and no cross-app federation. The narrow shape is the privacy boundary, not a temporary omission.
- **Timing-side-channel elimination.** The anti-enumeration guarantee is status-level on non-timeout paths. Extreme row-lock contention can produce a `503 storage_unavailable` after the five-second operation deadline; that is the acknowledged timing boundary, not a status oracle ([protocol.md:77](../contracts/protocol.md#L77)).
- **Multi-replica, crash, broker, or database-replica testing.** The verified environment is one API process and one PostgreSQL 15.16 instance in a disposable local Compose project. F3–F5 fault isolation and benchmarks are separate.
- **Zero-downtime migration.** v2 rejects v3, and v3 rejects v1/v2. Operators must drain older API instances before applying 003. A failed migration rolls back atomically, but a backup restore can discard invitations, acceptances, revocations, and keyed provisions; operators must reconcile access before reopening traffic ([invitations-discovery.md:21-25](../decisions/invitations-discovery.md#L21-L25)).
- **Historical creation order for backfilled rooms.** Migration 003 backfills every existing room with the migration transaction's `now()`. Discovery orders those ties by UUID, which is deterministic but is not the rooms' historical creation order. A production system that needs historical ordering would need a separate, populated creation timestamp, which F1.2 does not claim to reconstruct.
- **Automatic retry safety.** Keyed provisioning is safe to retry only with the same key and payload. The SDK deliberately does not retry accept, decline, revoke, or keyed create implicitly. Callers must persist the key and payload before sending and must decide what an uncertain response means for their own state ([protocol.md:13](../contracts/protocol.md#L13), [protocol.md:71](../contracts/protocol.md#L71)).

## 12. Evidence and acceptance

The implementation and test revision for this chapter is `cbdfa9f` (`cbdfa9f056ba8d00565769df6948649cc1cb898e`, branch `f1.2/invitations-discovery-idempotency`). The verification record is [F1.2.md:3](../engineering/evidence/F1.2.md#L3):

- `make check`: exit 0; 70 top-level Go tests across all 6 packages (`cmd/devissuer`, `cmd/messaging`, `internal/httpapi`, `internal/identity`, `internal/storage`, `migrations`) with `-race`, plus 22/22 Python SDK unit tests in 0.684 seconds.
- `make verify`: exit 0; disposable Compose stack, smoke (`PASS agent send and human history`), 22/22 SDK unit tests in 0.611 seconds, and 52/52 real-PostgreSQL integration tests (29 F0/F1.1 baseline tests + 23 new F1.2 tests) on PostgreSQL 15.16 in 102.994 seconds, followed by clean teardown and zero leaked triggers, functions, policies, or scratch databases.
- Schema checksums: `001_foundation.sql` `88c049327923268c77ced5d5461c2a389e42ac01a7fa4e5283060e159b8be539` (immutable), `002_group_manager_lookup.sql` `ebb822889891befe22476d0efd9f38955a0bb5d3e8e3df3fd19647cf5b263ccb` (immutable), `003_invitations_discovery_provisioning.sql` `83b1c4c1c83deae2614bdc33793f616234370b91d37a62eeab7c7468c34aaac9`. `MinSupportedVersion = MaxSupportedVersion = 3`.

The observed F1.2 guarantees are summarized at [F1.2.md:17-25](../engineering/evidence/F1.2.md#L17-L25): durable keyed provisioning with drift immunity and real HTTP barrier races; public structural discovery with microsecond keyset pagination and bounded cursors; the invitation lifecycle, authority, anti-enumeration, strict JSON, open-join closure, lazy expiry, and accepted replay; real PostgreSQL accept/revoke/accept/remove/authority-loss barriers; post-lock `statement_timestamp()` expiry with the `23514` microsecond probe; and fresh v0→v3, populated F0 v1→v3, and populated F1.1 v2→v3 upgrades. Historical F0 and F1.1 evidence remain untouched.

**Acceptance status.** Technical verification is complete at the stated scope. Owner comprehension, teach-back, and product acceptance remain pending; this chapter is the teaching material for that step, not a substitute for it.
