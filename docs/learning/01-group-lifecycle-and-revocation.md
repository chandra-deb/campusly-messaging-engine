# Chapter 1 — The Midnight Revocation

> **Field guide, Chapter 1.** Prerequisite: [Chapter 0, the foundation guide](field-guide.md). This chapter reads the F1.1 group-lifecycle implementation at verified revision `d7db8fc` and explains why the code has the shape it has, not merely what it does. Every `file:line` reference in this chapter was checked against that revision.

## 1. The story: four requests, one row

At `00:00:00.004` UTC, the `nightshift` group had forty-one committed messages and three members:

| Principal | Role | What it was doing |
| --- | --- | --- |
| `human:alice` | `manager` | Tapping **Leave** on a phone |
| `human:bob` | `manager` | Losing a device to a credential-rotation job |
| `agent:carol` | `member` | Sending the next operational update |
| `service:rotation-bot` | not a member | Calling `POST /v1/conversations/{id}/members/remove` |

The rotation job had already decided that Bob's device was compromised. `rotation-bot` held the narrow `members:write` scope and sent Bob's typed principal in a JSON body. At the same instant, Bob's phone retried a send with `client_key=handoff-7`; Bob's history poll with `after=41` was already in flight; and Alice's **Leave** request arrived. Four requests, one conversation row, one PostgreSQL database.

Under the design that shipped in F1.1, the four milliseconds resolve like this:

1. `RemoveMember` acquires `conversations(app, id) FOR UPDATE`, deletes Bob's `members` row, and commits `204`.
2. Bob's blocked `Send` wakes up, reads membership in a **new statement snapshot**, finds no row, and returns `404 unavailable`. No `messages` row, no `outbox` row.
3. Alice's blocked `Leave` wakes up after Bob's removal. Alice is now the sole manager and Carol is still a member. The last-manager rule rejects the leave with `409 last_manager`. Alice must have Carol promoted by a service with `members:write` before she can leave.
4. Bob's in-flight `History` was paused after taking its MVCC snapshot. It returns `200` with messages `1..41` — a consistent pre-revocation prefix — and never observes Carol's later `seq=42`. A fresh `History` call from Bob returns `404 unavailable`.

That is the whole chapter in miniature. The hard part was not deleting a row. The hard part was making four different requests agree on **which side of the revocation** they were on, while keeping the API's error surface uniform and the database free of deadlocks.

### 1.1 What the first bad version would have done

The naive F0 extension is tempting: expose the existing `role` column through a management endpoint, write one SQL statement that locks the conversation and counts managers, add `DELETE /members/{kind}/{sub}`, and let PostgreSQL sort it out. Here is what that version actually produces:

| Failure | User-visible symptom | Root cause |
| --- | --- | --- |
| **Post-revocation send** | Bob's `Send` commits `seq=42` after `RemoveMember` committed | The membership check was evaluated in the statement snapshot taken before the lock wait |
| **Orphaned group** | Alice's `Leave` commits; Carol remains with zero managers | Both last-manager checks read the other manager as present, then each wrote its own row (write skew) |
| **Retry oracle** | Removed Bob retries `handoff-7`; same text returns `200`, changed text returns `409` | Idempotency replay was checked before membership |
| **Torn history** | Bob's poll returns `seq=42` after revocation, or returns `404` while also returning messages | Membership and messages were read in different snapshots |
| **Disappearing subject** | `DELETE .../members/human/..` becomes a `301`; logs record `human:..` | Subject in the URL path, where Go's `ServeMux` canonicalizes `..` |
| **Cross-app collision** | A manager in `app=other` satisfies the last-manager check in `app=demo` | A query forgot `app=$1` |

None of these is hypothetical in the sense of "we think it could happen." Each is a concrete interleaving that the F1.1 barrier tests either reproduce or deliberately rule out. The rest of this chapter derives the boundaries that make the safe outcomes true.

## 2. The five tensions and the boundaries they forced

### 2.1 Trap 1 — one statement, two snapshots: `EvalPlanQual` and write skew

PostgreSQL's default `READ COMMITTED` takes a snapshot at the start of each **statement**, not each transaction. `SELECT ... FOR UPDATE` blocks when another transaction holds the row lock. When the blocker commits, PostgreSQL runs `EvalPlanQual`: it fetches the new version of the locked row, re-checks the qualifiers that apply to that row, and lets the statement continue. It does **not** restart the statement with a brand-new snapshot.

That distinction is easy to miss because the conversation row really is fresh after the wait. The problem is every *other* relation in the same statement. If the query is

```sql
WITH locked AS (
  SELECT last_seq FROM conversations
  WHERE app = $1 AND id = $2
  FOR UPDATE
), guard AS (
  SELECT count(*) FILTER (WHERE role = 'manager') AS managers
  FROM members, locked
  WHERE members.app = $1 AND members.conversation = $2
)
-- ... decide whether to send, delete, or demote ...
```

then the statement contains two different times. The `locked` CTE observes the row after the wait; the `guard` CTE is evaluated against the same statement snapshot, which was taken when the statement began. If a `DELETE FROM members` committed while the statement waited, the guard still sees the deleted row. The CTE is not a transaction boundary; it is one query plan with one snapshot.

Two failures follow directly:

- **Post-revocation write.** A `Send` that began before `RemoveMember` waits on the conversation lock, wakes after the removal commits, and still sees the member row in its guard. It commits a message after the revocation. The pre-F1.1 review identified exactly this shape with `FOR UPDATE OF c` joined to `members`; the join side was not re-fetched after the lock wait. See the original analysis in [reviews.md:134](../reviews.md#L134).
- **Last-manager write skew.** Two managers each demote themselves (or leave, or are removed) concurrently. Each transaction's guard reads the *other* manager as present. They write different `members` rows, so there is no unique-constraint violation and no direct row-write conflict. Both commit. The group is left with members and zero managers. This is write skew: the invariant is shared, but the writes are disjoint.

The obvious fixes fail for their own reasons. Adding `FOR UPDATE OF c, m` locks both sides, but the planner may visit `members` before `conversations`, reversing the lock order and creating deadlocks; it also serializes every member against every send, which is unnecessary. Re-checking the count in a trigger moves the same stale-snapshot problem into a less visible place.

The boundary F1.1 chose is deliberately boring: **two statements in one transaction, in a fixed order.**

1. Lock the parent: `SELECT kind FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE`.
2. Only then read or mutate `members`: a new statement gets a new `READ COMMITTED` snapshot, taken after the previous lock holder committed.

The code makes the order explicit:

- `lockConversationKind` is a separate function and a separate statement, with the comment explaining why: [conversations.go:290-296](../../internal/storage/conversations.go#L290-L296).
- `Leave` locks first, then reads the caller's role: [conversations.go:197-205](../../internal/storage/conversations.go#L197-L205).
- `RemoveMember` locks first, then reads the target's role: [conversations.go:225-239](../../internal/storage/conversations.go#L225-L239).
- `SetMemberRole` locks first, then reads the current role and the other-manager predicate: [conversations.go:256-282](../../internal/storage/conversations.go#L256-L282).
- `Send` locks first, then checks membership: [messages.go:42-51](../../internal/storage/messages.go#L42-L51).

**Invariant I1.** Every write against an existing conversation acquires `conversations(app, id) FOR UPDATE` before it reads or writes `members`, and the only lock order in the system is `conversations -> members`. No code path takes a member lock before the conversation lock.

**Why the order matters beyond correctness.** A single global lock order makes deadlock impossible for these operations: a sender waits for the conversation, a remover waits for the conversation, and neither can hold a member lock while waiting for the conversation. `Send` and revocation serialize on the same row, which is exactly the semantic we want: the group has one writer at a time.

**How to disprove it.** Pause `Send` after it acquires the conversation lock but before its membership statement; commit a member deletion; release `Send`. If a message commits, I1 is false. The shipped barrier tests exercise both directions of this race: [integration.py:621-652](../../tests/integration.py#L621-L652).

### 2.2 Trap 2 — a lock is not an update: `HEAP_XMAX_LOCK_ONLY` under `REPEATABLE READ`

`Leave` and `RemoveMember` never update the `conversations` row. They select `kind` (never `last_seq`, which only `Send` selects) under `FOR UPDATE`, then delete from `members` — while `SetMemberRole` locks `kind` under `FOR UPDATE` and updates `members`. The parent row's only trace of any membership mutation is a **lock**.

In PostgreSQL, a row that is locked but not updated has its `xmax` set to the locker's transaction ID and is marked `HEAP_XMAX_LOCK_ONLY`. There is no new tuple version. That matters under `REPEATABLE READ`, where a transaction's snapshot is fixed at its first query. A `Send` that began before the revocation, then waited on the parent lock, does not necessarily get PostgreSQL's `could not serialize access due to concurrent update` error, because there is no newer tuple version for its snapshot to conflict with. It can resume with its old snapshot and its second statement can still see the deleted member row. The revocation is silently bypassed.

The failure is subtle in the other direction too. If the parent *had* been updated, a `REPEATABLE READ` waiter would get a serialization failure (`40001`) and the API would map it to `503 storage_unavailable` — technically safe, but the wrong contract for a revoked sender, who should get a terminal `404`. The design wants a clean, uniform answer, not an isolation-level-dependent one.

The boundary is an explicit isolation level on every transaction:

```go
tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
```

It appears in `Create` ([conversations.go:124](../../internal/storage/conversations.go#L124)), `Join` ([conversations.go:167](../../internal/storage/conversations.go#L167)), `Leave` ([conversations.go:191](../../internal/storage/conversations.go#L191)), `RemoveMember` ([conversations.go:219](../../internal/storage/conversations.go#L219)), `SetMemberRole` ([conversations.go:250](../../internal/storage/conversations.go#L250)), `Send` ([messages.go:36](../../internal/storage/messages.go#L36)), and `migrations.Apply` ([migrate.go:83](../../migrations/migrate.go#L83)).

PostgreSQL's default is already `READ COMMITTED`, so why write it? Because a default is not a contract. A DSN option, a pool setting, a role-level `default_transaction_isolation`, or a future library change can silently move the session to `REPEATABLE READ`. The explicit option prevents a configuration change from silently introducing the anomaly. The decision records this directly: [membership.md:13](../decisions/membership.md#L13).

The same setting protects concurrent migrations. `Apply` takes an advisory transaction lock ([migrate.go:89](../../migrations/migrate.go#L89)). A second migrator waits for the first. Under `REPEATABLE READ`, the second migrator's snapshot could predate the first migrator's committed `schema_versions` rows and DDL; it could then replay `CREATE TABLE`/`CREATE INDEX` and fail with duplicate-object errors, or miss the committed version row. Under `READ COMMITTED`, each statement after the advisory lock sees the winner's committed state. `test_fresh_concurrent_migrators` starts two migrators against one empty scratch database and asserts both exit zero and the checksum rows are exact: [integration.py:278-303](../../tests/integration.py#L278-L303).

**Invariant I2.** No transaction in the engine relies on the server default. Every `BeginTx` names `sql.LevelReadCommitted`; no code path reads `members` for authorization after a lock wait under a snapshot older than that wait.

**How to disprove it.** Set `default_transaction_isolation=repeatable read` for the API's role and run the revocation barrier. If a post-revocation `Send` still returns `404`, the explicit isolation is doing its job. If a concurrent migration pair starts failing with duplicate DDL, the isolation claim is false.

### 2.3 Trap 3 — the subjects that vanish: `.`, `..`, `ServeMux`, and logs

`identity.go` validates subjects with

```go
var name = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")
```

at [identity.go:23](../../internal/identity/identity.go#L23), and `Principal.Valid` accepts a subject if that expression matches ([identity.go:30-33](../../internal/identity/identity.go#L30-L33)). The grammar is intentionally permissive. `.` and `..` are valid subjects. They are not hypothetical: `test_typed_principals_and_dot_subjects` provisions `human:.` and `human:..`, promotes them to manager, removes them, and verifies the exact typed principal each time ([integration.py:895-908](../../tests/integration.py#L895-L908)).

That is correct for identity. It is poison for a URL path. A route such as

```
DELETE /v1/conversations/{id}/members/{kind}/{sub}
```

puts `..` in a path segment. Go's `ServeMux` cleans paths and redirects `..` segments with `301` before the handler runs; `/members/human/..` canonicalizes to `/members/` and never reaches the intended handler. Even when the request does reach a handler, every ingress, proxy, and access log now records the subject. That is both a privacy leak and an injection surface for log pipelines: subjects are identity data, and `.`/`..` are exactly the strings that make path normalization surprising.

The boundary is body-addressed management:

- `POST /v1/conversations/{id}/members/remove` ([api.go:148](../../internal/httpapi/api.go#L148)).
- `POST /v1/conversations/{id}/members/role` ([api.go:149](../../internal/httpapi/api.go#L149)).

The conversation id is the only variable in the path, and it is validated as a UUID ([api.go:51](../../internal/httpapi/api.go#L51), [api.go:243-253](../../internal/httpapi/api.go#L243-L253)). The target principal travels in JSON:

```json
{"kind": "human", "sub": ".."}
```

The reference SDK sends exactly that and keeps the URL at `/members/remove`; its unit test asserts the URL and body for both `"."` and `".."`: [test_sdk.py:140-148](../../tests/test_sdk.py#L140-L148), with the client methods at [messaging.py:53-58](../../sdk/python/messaging.py#L53-L58).

The body is not parsed by a permissive decoder. `read` rejects a non-JSON `Content-Type` when one is present, caps the body at 64 KiB, rejects an empty body, and runs `validateStrictJSON` before `json.Unmarshal`: [api.go:329-350](../../internal/httpapi/api.go#L329-L350). The validator walks the target Go type and enforces:

- exact case-sensitive JSON keys (no `"SUB"` for `"sub"`);
- no duplicate keys (Go's default decoder would silently keep the last one);
- no `null` for string or slice fields;
- no unknown fields;
- exactly one top-level JSON value, with no trailing tokens.

The implementation is [api.go:352-436](../../internal/httpapi/api.go#L352-L436); the seed-member path adds its own role-aware strictness in [conversations.go:35-67](../../internal/storage/conversations.go#L35-L67). `leave` goes further: the departing identity comes only from the verified credential, so any body at all is `400 invalid_request`. `requireEmptyBody` rejects a positive `Content-Length` immediately and uses a zero-byte `MaxBytesReader` for chunked/unknown lengths ([api.go:438-453](../../internal/httpapi/api.go#L438-L453)).

**Invariant I3.** No principal subject appears in a URL path. Management targets are JSON bodies with exact, case-sensitive, duplicate-free keys. `leave` accepts no body at all.

**How to disprove it.** Send `POST /members/remove` with `sub=".."`; if the request is redirected, rejected for the wrong reason, or the subject appears in an access log, I3 is false. Send a body with `"SUB"` or two `"kind"` keys; if it is accepted, the strict decoder is not doing its job. The integration test covers the dot subjects end to end: [integration.py:895-908](../../tests/integration.py#L895-L908).

### 2.4 Trap 4 — the lock-free reader paradox: snapshot-linearizable revocation

The naive way to make `History` safe is to lock the membership row with `FOR SHARE` while reading messages. That adds contention, creates a second lock order (`members -> messages` or `members -> conversations`), and still has to reason about what a reader sees if revocation commits while it waits. F1.1 does none of that. `History` is one lock-free `READ COMMITTED` statement:

```sql
SELECT msg.id, msg.seq, msg.sender, msg.body
FROM members me
LEFT JOIN LATERAL (
  SELECT id, seq, sender, body
  FROM messages
  WHERE app = me.app AND conversation = me.conversation AND seq > $4
  ORDER BY seq LIMIT $5
) msg ON true
WHERE me.app = $1 AND me.conversation = $2 AND me.principal = $3
ORDER BY msg.seq
```

at [messages.go:79-82](../../internal/storage/messages.go#L79-L82).

The paradox: how can a reader that takes no locks be sure it never observes both `caller ∈ members` and a message sent after revocation? The answer is that it does not need locks; it needs **one snapshot**. The boundary is a single-statement MVCC read with no row locks: the statement snapshot is the linearization point, and `FOR SHARE` would add contention and a second lock order without improving the visibility cut. The snapshot already decides whether the caller and each message are on the same side of the revocation.

PostgreSQL assigns xids to writing transactions and builds a snapshot from `xmin`, `xmax`, and the in-progress xid list maintained in the `ProcArray`. Visibility is decided by commit status as of that snapshot, not by wall-clock completion. A transaction that commits after the snapshot remains invisible even if it commits before the query finishes. A transaction that committed before the snapshot is visible. That cut is the reader's linearization point.

Now consider the two relevant cases:

- **Snapshot before the revocation commit.** The `members` row's deleting transaction is in progress or not yet started, so the row is visible. Messages inserted by later transactions have `xmin` at or beyond the snapshot's `xmax`, or are in the in-progress list, so they are invisible. The reader returns a consistent prefix: membership plus only pre-revocation messages. It may return `200` after the revocation has already committed in wall-clock time; that is the tolerated in-flight case.
- **Snapshot after the revocation commit.** The `members` row's delete is committed and visible, so the `WHERE me.principal=$3` predicate yields zero rows. `member` never becomes true, and `History` returns `ErrHidden`, which the API maps to `404 unavailable` ([messages.go:88-105](../../internal/storage/messages.go#L88-L105), [api.go:293-301](../../internal/httpapi/api.go#L293-L301)).

Could a snapshot see membership and a `Send` that was *serialized after* the revocation? No. `Send` takes the same conversation lock and checks membership in a fresh statement ([messages.go:42-51](../../internal/storage/messages.go#L42-L51)). A `Send` that commits after the revocation committed must have started its membership check after the lock was released, so it sees no membership and aborts. A `Send` that committed before the revocation is pre-revocation by definition. The serialization order is the lock order; the snapshot order is the MVCC order; the two agree because revocation and send share the same parent lock.

There is a second subtlety in the same query: the `LEFT JOIN LATERAL` is doing anti-enumeration work, not just fetching messages. An authorized member with no messages still produces one row, with NULL message columns. The loop sets `member = true` on that row and returns an empty slice (`200 {"messages":[]}`). A non-member produces zero rows and gets `404`. If the query used an inner join, an empty history and a hidden room would be indistinguishable. The `member` flag and `seq.Valid` check are at [messages.go:88-105](../../internal/storage/messages.go#L88-L105). This is why `History` is one statement, not "check membership, then fetch messages."

**Invariant I4.** A `History` result is equivalent to a serial execution at its statement snapshot. If the caller's membership is visible, every returned message was committed before that snapshot. If the snapshot is after the caller's removal, the caller's membership is not visible and the response is `404`. A post-revocation `Send` can never appear in a snapshot that also sees the sender as a member.

**How to disprove it.** Pause `History` after its snapshot but before it returns rows. Commit a removal. Have a remaining member send a new message. Release the reader. If the reader returns the new `seq`, or returns `404` while also returning rows, I4 is false. `test_in_flight_history_keeps_its_snapshot` does exactly this with a restrictive RLS gate and a second advisory-lock claim: [integration.py:730-773](../../tests/integration.py#L730-L773).

### 2.5 Trap 5 — revocation is not a ban: retry privacy, rejoin, and the last manager

Three different lifecycle questions were often conflated in early drafts. F1.1 separates them into three boundaries: retry privacy at `Send`, membership semantics at `Join`, and one last-manager predicate at the two count-decreasing mutations.

#### 2.5.1 A removed sender's retry must be terminal and opaque

`Send` checks membership **before** it looks up the idempotency key:

```go
// Read membership in a fresh snapshot after the previous lock holder commits.
var member int
err = tx.QueryRowContext(ctx, "SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3", ...).Scan(&member)
if err != nil {
    return m, hidden(err)
}
err = tx.QueryRowContext(ctx, "SELECT id,seq,sender,body FROM messages WHERE app=$1 AND conversation=$2 AND sender=$3 AND client_key=$4", ...)
```

at [messages.go:46-52](../../internal/storage/messages.go#L46-L52). The order is the security property. If replay came first, a removed sender retrying a committed key with the same text would get the canonical `200`; with changed text, `409 key_conflict`. Either answer confirms that the key exists and that the message committed. Membership-first returns `404 unavailable` for both, writes nothing, and reveals nothing. The contract states this at [protocol.md:33](../contracts/protocol.md#L33) and the decision at [membership.md:19](../decisions/membership.md#L19).

**Invariant I5.** After removal, every `Send` retry — same text or changed text, known key or unknown key — is a terminal `404 unavailable` with zero rows written to `messages` or `outbox`.

#### 2.5.2 Revocation is not a ban; rejoin is a fresh ordinary membership

Leaving or being removed from an `admission=open` group deletes the membership row. It does not create a ban, a tombstone, or a new sequence epoch. `Join` is an open-group insert with the default role:

```sql
INSERT INTO members(app, conversation, principal)
VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING
```

at [conversations.go:183-186](../../internal/storage/conversations.go#L183-L186). Because leave/removal deleted the row, the insert creates a fresh row whose `role` defaults to `'member'` from the schema ([001_foundation.sql:12-17](../../migrations/001_foundation.sql#L12-L17)). A previous `manager` role is not restored. The group's messages are never deleted, so `last_seq` and every `seq >= 1` remain; a rejoin sees retained history with zero gaps, and existing cursors stay contiguous. The `(app, conversation, sender, client_key)` unique key also survives, so a pre-leave key replay returns the canonical message; changed text still conflicts ([001_foundation.sql:18-23](../../migrations/001_foundation.sql#L18-L23)).

The full sequence is demonstrated in `test_removed_sender_replay_and_open_rejoin` ([integration.py:654-673](../../tests/integration.py#L654-L673)): send `seq=1`; remove; retry same and changed text → `404`; history → `404`; Bob sends `seq=2`; Alice rejoins → `204`; `history(after=1)` returns exactly `[seq=2]`; `history(after=0)` returns `[seq=1, seq=2]`; replay of the pre-leave key returns the same `id` and `seq=1`; changed text → `409`; a new key gets `seq=3`.

The operational warning is easy to miss: **clients must not automatically retry `remove_member` on an uncertain failure.** `RemoveMember` is idempotent for an absent target ([conversations.go:233-236](../../internal/storage/conversations.go#L233-L236)), so a late retry after the member rejoined will silently remove the new membership. The decision calls this out explicitly at [membership.md:17](../decisions/membership.md#L17). Revocation is not a ban, but a stale removal retry is indistinguishable from a fresh removal.

**Invariant I6.** Open-group rejoin restores `role='member'`, retained history from `seq>=1`, and the original idempotency namespace. It never restores a prior manager role. A removal retry is not safe to automate.

#### 2.5.3 The last-manager rule is one predicate, not three special cases

Let:

- `K_before` = managers before the mutation,
- `K_after` = managers after the mutation,
- `M_after` = members after the mutation.

The rule is:

> Reject with `409 last_manager` iff `K_before >= 1 && K_after == 0 && M_after >= 1`.

Everything else follows:

| Operation | Target role | Other manager? | Other member? | Result |
| --- | --- | --- | --- | --- |
| leave / remove | manager | yes | any | `204` — `K_after >= 1` |
| leave / remove | manager | no | yes | `409 last_manager` — orphaned group |
| leave / remove | manager | no | no | `204` — `M_after == 0`, group becomes empty |
| leave / remove | member | any | any | `204` — no manager count is lost |
| demote | manager | yes | any | `204` — another manager remains |
| demote | manager | no | any | `409 last_manager` — target remains, so `M_after >= 1` |
| set role to member | member | any | any | `204` — same role, no-op |
| remove / set role | absent | — | — | remove: `204` idempotent; role: `404` |

The code implements the predicate twice, in the two places where a manager count can decrease:

- `deleteMember` checks only when the departing role is `manager`; it rejects when no other manager remains **and** another member remains ([conversations.go:305-321](../../internal/storage/conversations.go#L305-L321)).
- `SetMemberRole` checks only on a `manager -> member` transition; it rejects when no other manager remains ([conversations.go:271-282](../../internal/storage/conversations.go#L271-L282)).

The asymmetry between one-person demotion and one-person exit is not an accident. Demotion updates the target's role but keeps the row, so `M_after = 1`; the guard rejects. Exit deletes the target, so `M_after = 0`; the guard allows. A legacy F0 group with zero managers has `K_before = 0`, so ordinary member exits pass; a manager is bootstrapped explicitly with `set_member_role`, after which the guard activates. Because role assignment never creates membership, an empty group must be rejoined (if it is open) before a manager can be bootstrapped. The tests cover the full matrix: [integration.py:775-825](../../tests/integration.py#L775-L825), plus the unit truth table at [storage_test.go:217-255](../../internal/storage/storage_test.go#L217-L255) and [storage_test.go:258-295](../../internal/storage/storage_test.go#L258-L295).

**Invariant I7.** No committed mutation can produce `K_after == 0` with `M_after >= 1` if `K_before >= 1`. One-person exit is allowed; one-person demotion is not; legacy zero-manager groups remain valid until a manager is explicitly created.

## 3. The invariants, stated exactly

| ID | Invariant | Primary enforcement |
| --- | --- | --- |
| I1 | All existing-conversation writes lock `conversations(app,id) FOR UPDATE` first; the only lock order is `conversations -> members` | [conversations.go:290-296](../../internal/storage/conversations.go#L290-L296), [messages.go:42-51](../../internal/storage/messages.go#L42-L51) |
| I2 | Every storage and migration transaction explicitly uses `READ COMMITTED` | [conversations.go:124](../../internal/storage/conversations.go#L124), [messages.go:36](../../internal/storage/messages.go#L36), [migrate.go:83](../../migrations/migrate.go#L83) |
| I3 | Management targets are body-addressed; JSON keys are exact, case-sensitive, duplicate-free; `leave` has no body | [api.go:148-149](../../internal/httpapi/api.go#L148-L149), [api.go:352-453](../../internal/httpapi/api.go#L352-L453) |
| I4 | `History` is one MVCC statement; membership and messages share one snapshot; in-flight pre-revocation reads see only a pre-revocation prefix | [messages.go:77-107](../../internal/storage/messages.go#L77-L107) |
| I5 | Post-removal `Send` retries are terminal `404` with zero writes, regardless of key or text | [messages.go:46-52](../../internal/storage/messages.go#L46-L52) |
| I6 | Open-group rejoin restores `member` role and retained contiguous history; prior manager role is lost | [conversations.go:166-188](../../internal/storage/conversations.go#L166-L188) |
| I7 | `K_before >= 1 && K_after == 0 && M_after >= 1` is rejected uniformly | [conversations.go:305-321](../../internal/storage/conversations.go#L305-L321), [conversations.go:271-282](../../internal/storage/conversations.go#L271-L282) |
| I8 | Hidden, missing, cross-app, direct-room, and non-member lifecycle paths are uniform `404 unavailable` on non-timeout paths | [api.go:293-301](../../internal/httpapi/api.go#L293-L301), [conversations.go:323-328](../../internal/storage/conversations.go#L323-L328) |
| I9 | Schema is version 2 with contiguous versions, SHA-256 checksums, and no role rewrite of F0 rows | [migrate.go:79-182](../../migrations/migrate.go#L79-L182), [002_group_manager_lookup.sql:1-3](../../migrations/002_group_manager_lookup.sql#L1-L3) |

## 4. Three diagrams

### 4.1 Diagram 1 — lock and MVCC snapshot timeline

This is the `test_in_flight_history_keeps_its_snapshot` shape, plus Bob's terminal retry. Bob is removed; Carol remains and sends after the revocation; Bob's in-flight history snapshot never sees Carol's message.

```mermaid
sequenceDiagram
    autonumber
    participant REV as Revocation writer
    participant DB as PostgreSQL 15
    participant HIST as Bob History
    participant CAR as Carol Send
    participant BOB as Bob Send retry

    Note over HIST,DB: Bob takes snapshot S_h before revocation commits
    HIST->>DB: GET messages after=41
    DB-->>HIST: snapshot S_h fixed, statement paused at gate

    REV->>DB: BEGIN READ COMMITTED
    REV->>DB: SELECT kind FROM conversations FOR UPDATE
    DB-->>REV: kind=group, parent row locked
    REV->>DB: DELETE FROM members WHERE principal=human:bob
    REV->>DB: COMMIT
    DB-->>REV: 204

    CAR->>DB: POST messages client_key=k8
    DB-->>CAR: 200 seq=42 committed

    BOB->>DB: POST messages client_key=k7
    DB-->>BOB: membership absent, 404 unavailable
    Note over BOB,DB: replay lookup never runs and no row is written

    HIST->>DB: resume single MVCC statement
    DB-->>HIST: 200 messages 1..41 only, never seq=42
    Note over HIST: a fresh History after the commit returns 404
```

What to read off the diagram:

- Revocation and `Send` serialize on the parent row. Carol's `seq=42` is after the revocation; Bob's retry is not a message at all.
- Bob's `History` is not blocked by the revocation. It holds a snapshot, not a lock. Its result is a pre-revocation prefix.
- The timeline is not "the reader sees the latest data." It is "the reader sees one consistent cut." That is the contract.

### 4.2 Diagram 2 — group manager-count state machine

`K` is the manager count; `M` is the member count. The diagram names the five states the implementation actually produces. Every `204` edge preserves the last-manager invariant; every `409` edge would violate it.

```mermaid
stateDiagram-v2
    state "Legacy, 0 managers" as Legacy
    state "Governed, 2+ managers" as Governed
    state "Sole manager with others" as SoleWithOthers
    state "Sole manager, 1 member" as SoleOccupant
    state "Empty, 0 members" as Empty

    [*] --> Legacy: provision group, member roles only or omitted
    [*] --> Governed: provision with two or more managers
    [*] --> SoleWithOthers: provision with one manager and other members
    [*] --> SoleOccupant: provision with one manager alone

    Legacy --> SoleWithOthers: set_member_role to manager, others remain
    Legacy --> SoleOccupant: set_member_role to manager, sole member
    Legacy --> Legacy: leave or remove, members remain
    Legacy --> Empty: leave or remove the last member

    Governed --> Governed: leave, remove, or demote one of 3+ managers
    Governed --> SoleWithOthers: leave, remove, or demote one of two managers, others remain
    Governed --> SoleOccupant: leave or remove one of two managers, no other members

    SoleWithOthers --> Governed: promote a member to manager
    SoleWithOthers --> SoleWithOthers: remove or leave another member
    SoleWithOthers --> SoleOccupant: remove or leave the last other member
    SoleWithOthers --> SoleWithOthers: leave, remove, or demote the sole manager, 409 last_manager

    SoleOccupant --> SoleWithOthers: join a member on an open group
    SoleOccupant --> SoleOccupant: demote the sole manager, 409 last_manager
    SoleOccupant --> Empty: leave or remove the sole occupant, 204

    Empty --> Legacy: join on an open group, role member

    note right of SoleOccupant
      Reject when K_before at least 1, K_after is 0, and M_after at least 1.
      Demotion keeps the target, so one-person demotion is always rejected.
      Exit removes the target, so one-person exit empties the group and is allowed.
    end note
```

The two edges that answer the common exam question are both at `SoleOccupant`: demotion is a `409` self-loop, exit is a `204` transition to `Empty`. A legacy `Empty` group can be rejoined on an open group, but the returning principal is a plain `member`, so it lands in `Legacy`, not `SoleWithOthers`.

### 4.3 Diagram 3 — six-stage request authorization and anti-enumeration funnel

The order is visible in `authorize` and the operation handlers. The first failure wins; a later stage never runs.

```mermaid
flowchart TD
    A["Request to a v1 conversation endpoint"] --> B{"Stage 1: Bearer credential verifies?"}
    B -- "no" --> E401["401 invalid_credential"]
    B -- "yes" --> C{"Stage 2: scope present and principal kind allowed?"}
    C -- "no" --> E403["403 scope_denied"]
    C -- "yes" --> D{"Stage 3: UUID, body, query, and content type valid?"}
    D -- "no" --> E400["400 invalid_request"]
    D -- "yes" --> F{"Stage 4: store wired?"}
    F -- "no" --> E503["503 storage_unavailable"]
    F -- "yes" --> G{"Stage 5: caller or target authorized in this app?"}
    G -- "no" --> E404["404 unavailable"]
    G -- "yes" --> H{"Stage 6: last-manager or idempotency conflict?"}
    H -- "last_manager or key_conflict" --> E409["409 last_manager or key_conflict"]
    H -- "no" --> OK["200 canonical body or 204 empty"]
```

Two details are worth memorizing for the walkthrough (note that unmatched `/v1/*` paths and wrong HTTP methods short-circuit in `Handler()` to `404 unavailable` / `405 method_not_allowed` before Stage 1 Bearer verification, and `join` does not inspect a request body before checking `a.Store == nil`):

- **Stage 2 precedes Stage 3.** A caller lacking the scope gets `403` even if the conversation UUID is malformed. Scope is checked before resource syntax, deliberately.
- **Stage 4 is a wiring guard.** `errStoreNil` is not a database failure; every operation checks `a.Store == nil` after body validation and returns `503 storage_unavailable` if the API was constructed without a store. Real storage errors also map to `503` in the final `default` branch ([api.go:302-315](../../internal/httpapi/api.go#L302-L315)). The distinction matters in tests and in the "not a status oracle" argument: a timeout is not a `404`.

## 5. Annotated code-reading tour

Read this section with the files open. Each stop names the exact range, the question the code answers, and the trap it closes.

### 5.1 Migration 002 and the compatibility gate

Start with the smallest migration in the repository:

```sql
CREATE INDEX members_group_manager_lookup
 ON members (app, conversation, principal)
 WHERE role = 'manager';
```

at [002_group_manager_lookup.sql:1-3](../../migrations/002_group_manager_lookup.sql#L1-L3). It is a **partial** index: only manager rows are indexed, and the key is the exact predicate shape used by the guards (`app`, `conversation`, `principal`). It does not rewrite rows, does not add a `manager_count` column, and does not promote any existing F0 member. The partial predicate `role = 'manager'` also keeps the index small: it contains only manager rows.

The migration is registered as version 2 in the ordered registry:

- `MinSupportedVersion = 2`, `MaxSupportedVersion = 2`: [migrate.go:13-16](../../migrations/migrate.go#L13-L16).
- Embedded SQL and registry: [migrate.go:40-56](../../migrations/migrate.go#L40-L56).
- SHA-256 checksum computed at registration: [migrate.go:58-65](../../migrations/migrate.go#L58-L65).

`Apply` is the interesting part. Read it in five passes:

1. **Transaction and advisory lock.** `BeginTx` pins `READ COMMITTED` ([migrate.go:83](../../migrations/migrate.go#L83)); `pg_advisory_xact_lock(385962741)` serializes migrators without a table lock ([migrate.go:89](../../migrations/migrate.go#L89)).
2. **`schema_versions` bootstrap.** The table is created if absent, then `checksum` and `applied_at` are added if an older F0 table lacks them ([migrate.go:92-104](../../migrations/migrate.go#L92-L104)). This is what makes a populated F0 v1 database upgradeable without manual DDL.
3. **Existing rows and contiguity.** Read every version and checksum ([migrate.go:106-129](../../migrations/migrate.go#L106-L129)); reject a version above the maximum, an unknown version, or a non-contiguous `row.version != i+1` ([migrate.go:136-144](../../migrations/migrate.go#L136-L144)). A missing checksum on a legacy row is **backfilled** in place, not treated as a mismatch ([migrate.go:145-151](../../migrations/migrate.go#L145-L151)). A present but different checksum is `ErrChecksumMismatch`.
4. **Apply missing versions in order.** Only registry entries not already applied are executed; each successful SQL execution inserts its version and checksum ([migrate.go:155-165](../../migrations/migrate.go#L155-L165)). The whole thing commits atomically ([migrate.go:167](../../migrations/migrate.go#L167)); a failed migration rolls back the DDL and the version row together.
5. **Compatibility, not just migration.** `CheckCompatibility` requires `count > 0`, `minVer == 1`, `count == maxVer` (contiguous), and `MaxSupportedVersion` in range ([migrate.go:170-182](../../migrations/migrate.go#L170-L182)). The API calls it before serving and again from `/readyz` ([main.go:229-238](../../cmd/messaging/main.go#L229-L238)); an incompatible schema fails startup with `category="unsupported_schema"` and a low-cardinality `migration_version` field.

**What the tests prove.** `test_legacy_schema_backfill` creates an F0 v1 scratch database with legacy `schema_versions(version)` only, runs the F1.1 `api` container (it must refuse to start), runs `migrate` twice (both succeed), asserts the v2 checksums and partial index, and compares every seeded row before and after ([integration.py:305-374](../../tests/integration.py#L305-L374)). `assert_schema_v2` checks the exact index definition ends with `USING btree (app, conversation, principal) WHERE (role = 'manager'::text)` ([integration.py:376-394](../../tests/integration.py#L376-L394)). `test_startup_compatibility_gate` inserts a synthetic version `999` and asserts the API exits nonzero with `unsupported_schema` and `migration_version=999`, then checks that a bad DSN's error log does not leak the DSN ([integration.py:410-444](../../tests/integration.py#L410-L444)).

**Operational caveat.** `CREATE INDEX` is not `CONCURRENTLY`, and it runs inside the migration transaction. On a large production `members` table it takes a share lock and blocks writes for the build. The local F1.1 lab is small and the window is negligible; a production deployment should use a maintenance window or a separately managed `CREATE INDEX CONCURRENTLY`. This is a scheduling concern, not a correctness one, and it does not change the schema version contract.

### 5.2 Role-aware creation and strict seed decoding

Read `SeedMember` first: [conversations.go:25-33](../../internal/storage/conversations.go#L25-L33). The struct has `Kind`, `Subject`, and an optional `Role`. The custom `UnmarshalJSON` is the whole point of the section: [conversations.go:35-67](../../internal/storage/conversations.go#L35-L67). It distinguishes three cases that Go's default decoder would collapse:

- **Role omitted.** The key is absent; `out.Role` stays `""`; `validateMembers` later defaults it to `member` ([conversations.go:104-111](../../internal/storage/conversations.go#L104-L111)).
- **Role explicitly `""` or `null`.** The key is present, so the decoder parses it and rejects anything that is not `member` or `manager` ([conversations.go:54-60](../../internal/storage/conversations.go#L54-L60)). This prevents "explicit empty means default" ambiguity.
- **Unknown key or wrong case.** The `default` branch rejects it ([conversations.go:61-63](../../internal/storage/conversations.go#L61-L63)); a `"SUB"` key is not the `sub` tag. The unit test enumerates omitted, explicit, empty, null, invalid, uppercase, unknown, and null-object cases: [storage_test.go:56-96](../../internal/storage/storage_test.go#L56-L96).

`validateMembers` then enforces the conversation-level rules: 1–64 members, valid visibility/admission, a direct pair is exactly two private/managed members, group roles are only `member` or `manager`, duplicate typed principals are rejected even if their roles differ, and a direct member may not carry an explicit role ([conversations.go:81-117](../../internal/storage/conversations.go#L81-L117)). The direct-role rule is why `role: "member"` on a direct seed is `400`, while an omitted role is fine: direct pairs have no manager concept, and a silent role would be a lie.

`Create` then opens `READ COMMITTED` ([conversations.go:124](../../internal/storage/conversations.go#L124)), sorts the two direct IDs to form the canonical `direct_pair` ([conversations.go:130-134](../../internal/storage/conversations.go#L130-L134)), resolves a concurrent direct insert with `ON CONFLICT DO NOTHING` and a fresh lookup in the new snapshot ([conversations.go:142-150](../../internal/storage/conversations.go#L142-L150)), inserts the group row for a group ([conversations.go:151-157](../../internal/storage/conversations.go#L151-L157)), and batches all members in one `unnest` insert with their roles ([conversations.go:158-160](../../internal/storage/conversations.go#L158-L160)). Group creation always allocates a new ID; direct provisioning is canonical and idempotent by pair.

**Read this for the role path, not just the happy path.** The seed decoder is the only place where a client can choose a manager role at creation. It is strict, app-scoped later by `Create`'s `app` parameter, and it never accepts a role on a direct pair.

### 5.3 Lock, then a fresh statement: the four mutators

Read the four mutators together. The repetition is intentional; each one tells the same story with a different post-lock check.

**`Leave` — [conversations.go:190-213](../../internal/storage/conversations.go#L190-L213).** Begin `READ COMMITTED`; `lockConversationKind` locks the parent ([conversations.go:197](../../internal/storage/conversations.go#L197)); `memberRole` reads the caller in a new statement ([conversations.go:202](../../internal/storage/conversations.go#L202)); the membership check happens **before** the kind check, so a non-member of a direct room and a non-member of a group both get the same `ErrHidden`; only then is `kind != "group"` rejected ([conversations.go:201-208](../../internal/storage/conversations.go#L201-L208)); `deleteMember` applies the last-manager guard ([conversations.go:209](../../internal/storage/conversations.go#L209)).

**`RemoveMember` — [conversations.go:215-244](../../internal/storage/conversations.go#L215-L244).** Validate the target before touching the database ([conversations.go:216-218](../../internal/storage/conversations.go#L216-L218)); lock the parent ([conversations.go:225](../../internal/storage/conversations.go#L225)); reject direct rooms ([conversations.go:229-231](../../internal/storage/conversations.go#L229-L231)); read the target role ([conversations.go:233](../../internal/storage/conversations.go#L233)). If the target is absent, commit and return `204` — idempotent removal ([conversations.go:234-236](../../internal/storage/conversations.go#L234-L236)). Otherwise `deleteMember` guards and deletes ([conversations.go:240](../../internal/storage/conversations.go#L240)). The asymmetry with `SetMemberRole` is deliberate: removing an absent target is a safe retry, while assigning a role to an absent target must not create membership.

**`SetMemberRole` — [conversations.go:246-288](../../internal/storage/conversations.go#L246-L288).** Validate target and role ([conversations.go:247-249](../../internal/storage/conversations.go#L247-L249)); lock ([conversations.go:256](../../internal/storage/conversations.go#L256)); reject direct rooms ([conversations.go:260-262](../../internal/storage/conversations.go#L260-L262)); read the current role ([conversations.go:264](../../internal/storage/conversations.go#L264)). An absent target maps to `ErrHidden` ([conversations.go:265-267](../../internal/storage/conversations.go#L265-L267)), so role assignment never creates membership. Same role is an idempotent `204` ([conversations.go:268-270](../../internal/storage/conversations.go#L268-L270)). A `manager -> member` transition runs the other-manager `EXISTS` predicate ([conversations.go:271-282](../../internal/storage/conversations.go#L271-L282)); a `member -> manager` promotion skips it and updates ([conversations.go:283-286](../../internal/storage/conversations.go#L283-L286)).

**`deleteMember` — [conversations.go:305-321](../../internal/storage/conversations.go#L305-L321).** The guard only runs for a manager row. It reads two `EXISTS` booleans in one statement: is there another manager, and is there another member at all? If there is no other manager **and** there is another member, return `ErrLastManager` ([conversations.go:306-318](../../internal/storage/conversations.go#L306-L318)). Otherwise delete exactly the typed principal ([conversations.go:319-320](../../internal/storage/conversations.go#L319-L320)). Note what it does not do: it does not count all managers, it does not scan the group, and it does not use a denormalized counter. The partial index makes the other-manager lookup cheap, and the `members` primary key covers the other-member lookup; the guard performs a fixed number of SQL probes (two `EXISTS`), each an index lookup, rather than an O(members) application-side loop.

`lockConversationKind` is worth reading as a standalone lesson: the comment says why it exists, and the SQL is exactly one statement ([conversations.go:290-296](../../internal/storage/conversations.go#L290-L296)). If you inline this SQL into a larger statement, you lose the fresh snapshot and reopen Trap 1. `memberRole` is deliberately a separate statement for the same reason ([conversations.go:298-303](../../internal/storage/conversations.go#L298-L303)). `hidden` is the uniform mapping from `sql.ErrNoRows` to `ErrHidden` ([conversations.go:323-328](../../internal/storage/conversations.go#L323-L328)). Every predicate in these functions binds `app` alongside the conversation and principal; `test_cross_app_colliding_uuid` creates a second group with the same UUID in `app='other'`, puts two managers in it, and proves that mutations in `app='demo'` neither satisfy the demo guard from the other app's rows nor touch them ([integration.py:910-932](../../tests/integration.py#L910-L932)).

**What to notice in the unit tests.** Between them, `TestLeave` and `TestRemoveMember` enumerate missing conversation, non-member group, non-member direct, member direct, ordinary member, last manager with others, sole manager, and another manager remains ([storage_test.go:217-255](../../internal/storage/storage_test.go#L217-L255)). `TestSetMemberRole` does the same for invalid target/role, already manager, promote, demote-last, and demote-with-another-manager ([storage_test.go:258-295](../../internal/storage/storage_test.go#L258-L295)). These are not integration tests; they use a scripted `database/sql` driver to assert the exact statement sequence and isolation option, which is how the "two statements, not one" property is protected against refactoring.

### 5.4 `Send`: membership before replay

Read `Send` top to bottom: [messages.go:31-76](../../internal/storage/messages.go#L31-L76).

1. **Validate before the transaction.** `Send.Validate` checks the `client_key` grammar `^[A-Za-z0-9._-]{1,128}$`, a non-blank body, an 8192-byte cap, and no NUL byte ([messages.go:22-29](../../internal/storage/messages.go#L22-L29)). Validation failure is `ErrInvalid`, mapped to `400`.
2. **Begin `READ COMMITTED`** ([messages.go:36](../../internal/storage/messages.go#L36)).
3. **Lock the parent and read `last_seq`** in one statement ([messages.go:42](../../internal/storage/messages.go#L42)). This is statement 1; it also establishes the lock order.
4. **Check membership in a fresh statement** ([messages.go:46-51](../../internal/storage/messages.go#L46-L51)). `sql.ErrNoRows` becomes `ErrHidden` via `hidden`, so a non-member or a just-removed member gets `404`, not `403` and not a message.
5. **Only then look up the replay key** ([messages.go:52-61](../../internal/storage/messages.go#L52-L61)). Same text commits and returns the canonical message; changed text returns `ErrConflict` (`409 key_conflict`).
6. **New message path.** `seq = last_seq + 1`, insert the message with `RETURNING id` ([messages.go:62-68](../../internal/storage/messages.go#L62-L68)), update `conversations.last_seq` ([messages.go:69-71](../../internal/storage/messages.go#L69-L71)), insert the outbox row with `message.created.v1` ([messages.go:72-74](../../internal/storage/messages.go#L72-L74)), commit ([messages.go:75](../../internal/storage/messages.go#L75)). The message, sequence, and outbox record commit atomically.

The order of steps 4 and 5 is the security boundary. A removed sender cannot use the idempotency namespace as an oracle, and cannot resurrect a message by replaying a pre-removal key. The contract states it at [protocol.md:33](../contracts/protocol.md#L33).

### 5.5 `History`: one statement, no locks

Read [messages.go:77-107](../../internal/storage/messages.go#L77-L107) as a single unit.

- The comment at line 78 states the design: one snapshot distinguishes an authorized empty page from a hidden room.
- The query at lines 79–82 is a `members` row `LEFT JOIN LATERAL` a bounded, ordered `messages` subquery. The member row is the authorization gate; the lateral subquery is the data. There is no explicit transaction and no `FOR UPDATE`/`FOR SHARE`. Like every PostgreSQL `SELECT`, it takes an implicit `ACCESS SHARE` relation lock, but that does not block row writes and is not the membership lock this design avoids.
- The loop sets `member = true` for every row returned, including the NULL-message row that a member with an empty page produces ([messages.go:88-91](../../internal/storage/messages.go#L88-L91)). `seq.Valid` filters the NULL into "no message" ([messages.go:96-98](../../internal/storage/messages.go#L96-L98)).
- If no row was returned, the caller was not a member: `ErrHidden` ([messages.go:103-105](../../internal/storage/messages.go#L103-L105)).

The `LEFT JOIN` is not cosmetic. With an inner join, a member with zero messages would produce zero rows, indistinguishable from a non-member, and the API would return `404` for an authorized empty page. The test `test_atomic_send_and_cursor` checks `history(after=18) == []` for a member at the end of the stream ([integration.py:186-199](../../tests/integration.py#L186-L199)); `test_in_flight_history_keeps_its_snapshot` checks the snapshot boundary ([integration.py:730-773](../../tests/integration.py#L730-L773)).

### 5.6 HTTP: the six-stage funnel

The route table is the first thing to read: [api.go:145-151](../../internal/httpapi/api.go#L145-L151). Note that `leave`, `members/remove`, and `members/role` are all `POST`; the target is never a path segment. The `authorize` wrapper is [api.go:202-317](../../internal/httpapi/api.go#L202-L317):

- **401** before anything else: missing/malformed bearer, nil verifier, or `Verify` failure ([api.go:208-231](../../internal/httpapi/api.go#L208-L231)).
- **403** next: `!c.Allows(scope)` or a `serviceOnly` route with a non-service principal ([api.go:232-242](../../internal/httpapi/api.go#L232-L242)). This is why a human carrying `members:write` still gets `403` on management routes: scope alone is not enough; the kind must be `service`.
- **400** for a malformed conversation UUID ([api.go:243-253](../../internal/httpapi/api.go#L243-L253)). This happens before body parsing, so a bad UUID with a bad body is still `400 invalid_request`.
- **Operation timeout** is five seconds ([api.go:255-257](../../internal/httpapi/api.go#L255-L257)). This is the acknowledged timing boundary: extreme lock contention can surface as `503 storage_unavailable` after the operation deadline, not `404`. The anti-enumeration guarantee is status-level on non-timeout paths, not a timing-side-channel guarantee.
- **Error mapping** is a `switch` on sentinel errors: `ErrInvalid -> 400`, `ErrConflict -> 409 key_conflict`, `ErrLastManager -> 409 last_manager`, `ErrHidden -> 404 unavailable`, and everything else -> `503 storage_unavailable` ([api.go:258-315](../../internal/httpapi/api.go#L258-L315)). `problem` writes only `{"error": code}` ([api.go:325-327](../../internal/httpapi/api.go#L325-L327)); no SQL, table, constraint, or subject leaks into the response.
- **No `Cache-Control` ambiguity:** `authorize` sets `no-store` on every `/v1` response ([api.go:206](../../internal/httpapi/api.go#L206)).

The body and query validators are separate from the wrapper:

- `read` rejects a non-JSON content type when present, an empty body, an oversized body, invalid strict JSON, and trailing tokens ([api.go:329-350](../../internal/httpapi/api.go#L329-L350)).
- `validateStrictJSON` and `validateStrictValue` implement exact keys, duplicate rejection, null rejection, unknown-field rejection, slices, strings, and EOF ([api.go:352-436](../../internal/httpapi/api.go#L352-L436)).
- `requireEmptyBody` implements the no-body contract for `leave` ([api.go:438-453](../../internal/httpapi/api.go#L438-L453)).
- The `history` handler validates `after >= 0` and `1 <= limit <= 100`, rejects duplicate/unknown query parameters, and returns `{"messages":[]}` rather than `null` for an empty page ([api.go:559-597](../../internal/httpapi/api.go#L559-L597)).

The operation handlers are thin by design: `leave` calls `requireEmptyBody`, checks `Store`, and calls `Leave` ([api.go:485-497](../../internal/httpapi/api.go#L485-L497)); `removeMember` parses the target, validates it, and calls `RemoveMember` ([api.go:499-515](../../internal/httpapi/api.go#L499-L515)); `setMemberRole` parses the anonymous `{kind,sub,role}` body, validates the target and role, and calls `SetMemberRole` ([api.go:517-538](../../internal/httpapi/api.go#L517-L538)); `send` validates the body and calls `Send` ([api.go:540-557](../../internal/httpapi/api.go#L540-L557)). There is no business logic in the handlers that could drift from the storage invariants.

**The log-hygiene point.** Every completion log carries `operation`, `status`, `outcome`, and `duration_ms`; storage failures add a low-cardinality `category` and, where available, SQLSTATE/table/constraint ([api.go:260-315](../../internal/httpapi/api.go#L260-L315), [api.go:55-84](../../internal/httpapi/api.go#L55-L84)). No log line carries the principal, the subject, the message body, or the JSON body. That is why body-addressed management is not just a routing fix; it keeps identity data out of the access-log path entirely.

### 5.7 Python SDK: no redirects, no implicit retries

The reference client is deliberately small: [messaging.py:20-39](../../sdk/python/messaging.py#L20-L39).

- `NoRedirect` returns `None` from `redirect_request`, so a `301` from path canonicalization or a proxy becomes an `HTTPError`, not a silent follow ([messaging.py:15-17](../../sdk/python/messaging.py#L15-L17), [messaging.py:24](../../sdk/python/messaging.py#L24)).
- `request` sets `Authorization` and `Content-Type: application/json`, encodes the body, uses a 10-second timeout, returns `None` on `204`, and converts an `HTTPError` body into `MessagingError(status, code)` ([messaging.py:26-39](../../sdk/python/messaging.py#L26-L39)). Network exceptions are not wrapped, so callers can distinguish "uncertain" from "server said no."
- `provision` documents the role exception: group member dicts may carry `role`, direct members must stay strict principals ([messaging.py:41-45](../../sdk/python/messaging.py#L41-L45)).
- `join`, `leave`, `remove_member`, and `set_member_role` map exactly to the body-addressed API ([messaging.py:47-58](../../sdk/python/messaging.py#L47-L58)).
- `path` quotes the room ID with `quote(room, safe="")`, so a slash or space cannot escape the path segment ([messaging.py:60-62](../../sdk/python/messaging.py#L60-L62)).
- `send` and `history` are thin wrappers ([messaging.py:64-69](../../sdk/python/messaging.py#L64-L69)).

The client does not retry `remove_member`, and it does not generate a new `client_key` on timeout. That is the correct default; the decision warns that automatic removal retries can remove a subsequent rejoin ([membership.md:17](../decisions/membership.md#L17)), and the protocol requires the caller to persist the original key and body before sending ([protocol.md:17](../contracts/protocol.md#L17)).

### 5.8 Barrier tests: how the claims are falsified

The integration suite is not a happy-path suite. It builds deliberate interleavings and observes PostgreSQL's own lock graph. Read the harness before the tests:

- **Disposable-lab guard.** `disposable_compose()` refuses to run unless the Compose project matches `msg-f0-<hex>`, the sentinel file exists, and the token matches the project ([integration.py:25-57](../../tests/integration.py#L25-L57)). This is why the suite can create triggers, policies, and scratch databases without touching a shared instance.
- **Advisory gate.** `advisory_gate` opens a psql transaction that holds `pg_advisory_xact_lock(19480, 1)` and prints its backend PID; ending the transaction releases only the gate ([integration.py:532-557](../../tests/integration.py#L532-L557)).
- **Blocker observation.** `waiting_backend` polls `pg_stat_activity` for an active `messaging` backend whose `pg_blocking_pids(pid)` contains the expected blocker and whose predicate matches ([integration.py:558-574](../../tests/integration.py#L558-L574)). `wait_at_gate` adds `wait_event='advisory' AND backend_xmin IS NOT NULL` to prove the HTTP backend has an active snapshot ([integration.py:576-580](../../tests/integration.py#L576-L580)).
- **Ordered writes.** `ordered_writes` installs a `BEFORE INSERT/DELETE/UPDATE` trigger on `members` or `messages` that takes the advisory gate; the first request pauses inside its write statement, after its conversation lock, and the second request is submitted once the first is provably at the gate ([integration.py:582-614](../../tests/integration.py#L582-L614)). The trigger is dropped in a `finally`.
- **HTTP-level actor.** `response` keeps the raw status and JSON so race assertions can distinguish `204`, `404`, and `409` without the SDK unwrapping success ([integration.py:519-530](../../tests/integration.py#L519-L530)).

Then read the two orderings of the send/revocation barrier:

- **Revocation first.** For both `leave` and `remove`, the first request is the revocation, paused at the `members` `DELETE`; the second is Alice's `Send`, which blocks on the conversation row. The assertions: revocation `204`, send `404 unavailable`, remaining roles `{"human:b": "member"}`, and zero messages/outbox rows ([integration.py:621-633](../../tests/integration.py#L621-L633)).
- **Send first.** The first request is Alice's `Send`, paused at the `messages` `INSERT`; the revocation blocks on the conversation row. The assertions: send `200` with `seq=1`, revocation `204`, a later send `404`, and exactly one message/outbox row ([integration.py:635-652](../../tests/integration.py#L635-L652)). This proves the serialization is a real order, not a blanket rejection of one operation.

The last-manager race test runs four ordered pairings — `leave/leave`, `remove/remove`, `demote/leave`, `leave/demote` — on a group with two managers and one member. The first mutation commits `204`; the second blocks, reads a fresh post-lock snapshot, and returns `409 last_manager`; the final role map preserves exactly one manager ([integration.py:675-706](../../tests/integration.py#L675-L706)).

The history test is the most delicate. It installs a restrictive RLS policy on `members` for `human:a` that calls `test_gate_history()`; the function claims a second advisory lock and then waits on the main gate, so only the history statement's membership read is paused, while the removal's `DELETE` that reads the same row is not blocked ([integration.py:730-753](../../tests/integration.py#L730-L753)). The sequence: history starts and is provably at the gate with a snapshot; removal commits `204`; Bob sends `seq=2`; history is released. It returns `200` with only `[seq=1]`; a fresh history call returns `404`; Bob still sees `[seq=1, seq=2]` ([integration.py:754-765](../../tests/integration.py#L754-L765)). The `finally` block disables RLS and drops the policy and function ([integration.py:766-773](../../tests/integration.py#L766-L773)). This is the empirical proof of I4.

The lifecycle tests fill out the matrix: legacy zero-manager bootstrap and `409` activation ([integration.py:775-792](../../tests/integration.py#L775-L792)), sole manager with others ([integration.py:794-815](../../tests/integration.py#L794-L815)), sole occupant demote-vs-exit ([integration.py:817-825](../../tests/integration.py#L817-L825)), scope/kind denial ([integration.py:827-846](../../tests/integration.py#L827-L846)), direct immutability and invalid bodies ([integration.py:848-867](../../tests/integration.py#L848-L867)), hidden/idempotent management ([integration.py:869-893](../../tests/integration.py#L869-L893)), dot subjects ([integration.py:895-908](../../tests/integration.py#L895-L908)), and cross-app colliding UUID isolation ([integration.py:910-932](../../tests/integration.py#L910-L932)).

## 6. Hands-on fault drills

These drills run against the disposable local Compose stack. They are designed to be safe: the development volume is branch-scoped, and the schema-gate drill inserts a synthetic version row that you delete in the same drill. Do not run the schema-gate drill against a shared database.

### 6.0 Common setup

From the repository root:

```bash
make up
make smoke

export PROJECT="$(make -s project)"
export PORT="$(docker compose --env-file .local/dev.env -p "$PROJECT" port api 8090 | awk -F: '{print $NF}')"
export MESSAGING_PORT="$PORT"
export BASE="http://127.0.0.1:$PORT"
```

`make up` builds the API image, starts PostgreSQL, runs the `migrate` service, and starts the API; `make smoke` waits for `/readyz` and performs one send/history round trip. The Compose port and API environment are defined at [compose.yaml:34-48](../../compose.yaml#L34-L48); the Make targets at [Makefile:18-27](../../Makefile#L18-L27). The Python helpers in [smoke.py:31-42](../../scripts/smoke.py#L31-L42) mint tokens with `.local/devissuer` and point the SDK at `BASE`.

A quick token sanity check:

```bash
.local/devissuer token .local/issuer human alice "join leave send history"
```

The first argument after the issuer directory is the principal kind, then the subject, then the exact space-separated scopes.

### 6.1 Drill 1 — hold the row lock, watch `Send` wait, then `404`

This drill reproduces the "revocation holds the parent lock" side of the barrier without the test harness. The psql session plays the revocation writer: it locks the conversation row, deletes Alice's membership, and holds the transaction open. The HTTP `Send` blocks on the same row. When the psql session commits, the blocked `Send` takes its membership statement in a fresh snapshot and returns `404`.

**Terminal 1 — create a two-person group and capture its ID.**

```bash
ROOM=$(python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client

svc = client("service", "drill1-adapter", "provision")
room = svc.provision("group", [
    {"kind": "human", "sub": "alice"},
    {"kind": "human", "sub": "bob"},
])
print(room)
PY
)
echo "$ROOM"
```

`PROJECT`, `MESSAGING_PORT`, `BASE`, and `ROOM` are local to Terminal 1. Save them to a scratch env file in `/tmp` and source it in Terminals 2–5 so every shell targets the same branch-scoped Compose project and loopback port:

```bash
printf 'export PROJECT=%q MESSAGING_PORT=%q BASE=%q ROOM=%q\n' \
  "$PROJECT" "$MESSAGING_PORT" "$BASE" "$ROOM" > /tmp/f11-drill1.env
```

In each of Terminals 2–5, start with `source /tmp/f11-drill1.env`. (Remove `/tmp/f11-drill1.env` after finishing the drill.)

**Terminal 2 — open psql and hold the transaction.**

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" exec db \
  psql -X -U postgres -d messaging -v room="$ROOM"
```

At the psql prompt:

```sql
BEGIN;
SELECT id, last_seq FROM conversations
 WHERE app = 'demo' AND id = :'room'
 FOR UPDATE;
DELETE FROM members
 WHERE app = 'demo' AND conversation = :'room' AND principal = 'human:alice';
-- Do not commit yet.
```

The `SELECT ... FOR UPDATE` and the `DELETE` are two statements in the psql transaction. The `DELETE` is the simulated revocation; the parent row lock is held until `COMMIT`.

**Terminal 3 — fire the blocked `Send`.**

```bash
ROOM="$ROOM" python3 - <<'PY'
import os
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import MessagingError

alice = client("human", "alice", "send history")
try:
    print(alice.send(os.environ["ROOM"], "blocked-1", "must not commit"))
except MessagingError as error:
    print("send returned", error.status, error.code)
PY
```

It will not print immediately; it is waiting on the parent row.

**Terminal 4 — inspect the lock graph.**

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c "
    SELECT pid, state, wait_event_type, wait_event, left(query, 70) AS query
    FROM pg_stat_activity
    WHERE datname = 'messaging' AND wait_event_type = 'Lock';"

docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c "
    SELECT pid, pg_blocking_pids(pid) AS blockers
    FROM pg_stat_activity
    WHERE datname = 'messaging' AND cardinality(pg_blocking_pids(pid)) > 0;"
```

You should see the `Send` backend waiting with the psql backend in `pg_blocking_pids`. The `Send` query text is the `SELECT last_seq FROM conversations ... FOR UPDATE` statement, because that is the statement that blocks.

**Terminal 2 — commit immediately.**

```sql
COMMIT;
```

**Expected result in Terminal 3:** `send returned 404 unavailable`, and no message was written.

**Terminal 5 — verify the negative.**

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c "
    SELECT count(*) AS messages FROM messages
    WHERE app = 'demo' AND conversation = '$ROOM';"
```

The shell expands `$ROOM` inside the double-quoted `-c` string. Expected `0`. Check `outbox` the same way; also `0`.

**The five-second lesson.** The API wraps the operation in a five-second context ([api.go:255-257](../../internal/httpapi/api.go#L255-L257)). If you leave the psql transaction open longer than that, the `Send` returns `503 storage_unavailable` after the operation deadline, not `404`. That is the acknowledged timing boundary, not a correctness bug: the request could not determine whether the revocation committed, so it reports storage unavailability rather than guessing. To see the `404`, commit within the budget.

### 6.2 Drill 2 — exercise the `409 last_manager` boundary live

This drill walks the state machine from Diagram 2. It uses three service/human clients and prints every status. The expected results are in the comments.

```bash
python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import MessagingError

provisioner = client("service", "drill2-adapter", "provision")
manager = client("service", "drill2-management", "members:write")
alice = client("human", "alice", "join leave send history")
bob = client("human", "bob", "join leave send history")
A = {"kind": "human", "sub": "alice"}
B = {"kind": "human", "sub": "bob"}
AM = dict(A, role="manager")

def show(label, fn):
    try:
        value = fn()
        print(f"{label}: OK {value!r}")
    except MessagingError as error:
        print(f"{label}: HTTP {error.status} {error.code}")

# Legacy zero-manager group: no explicit roles.
legacy = provisioner.provision("group", [A, B], admission="open")
show("legacy bob leave", lambda: bob.leave(legacy))                 # 204
show("legacy bob rejoin", lambda: bob.join(legacy))                 # 204
show("bootstrap alice manager", lambda: manager.set_member_role(legacy, **A, role="manager"))  # 204
show("sole manager alice leave", lambda: alice.leave(legacy))       # 409 last_manager
show("sole manager alice remove", lambda: manager.remove_member(legacy, **A))  # 409 last_manager
show("sole manager alice demote", lambda: manager.set_member_role(legacy, **A, role="member"))  # 409 last_manager
show("promote bob manager", lambda: manager.set_member_role(legacy, **B, role="manager"))  # 204
show("two managers alice leave", lambda: alice.leave(legacy))       # 204

# One-person manager: demotion is rejected, exit is allowed.
solo_manager = provisioner.provision("group", [AM])
show("solo manager demote", lambda: manager.set_member_role(solo_manager, **A, role="member"))  # 409 last_manager
show("solo manager leave", lambda: alice.leave(solo_manager))       # 204

# One-person ordinary member: exit is allowed and empties the group.
solo_member = provisioner.provision("group", [A])
show("solo member leave", lambda: alice.leave(solo_member))         # 204
PY
```

Read the output as the state machine:

- The legacy group starts at `Legacy`. Bob's ordinary leave and rejoin are `204`; no manager exists, so no guard fires.
- Bootstrapping Alice to `manager` moves the group to `SoleWithOthers` (Alice manager, Bob member). Alice's leave, removal, and demotion are all `409 last_manager`.
- Promoting Bob to manager moves the group to `Governed`. Alice's leave is now `204`, leaving Bob as the sole manager (and sole member after Alice leaves, since Bob is the only one left; that is `SoleOccupant`, and Bob could leave to reach `Empty`).
- A one-person manager group is `SoleOccupant`. Demotion is `409` because the target stays; leave is `204` because `M_after = 0`.
- A one-person ordinary member group is `Legacy`. Leave is `204` and empties it.

If you want to see the raw roles, query `members` in psql after each step. The audit query is in the test helper at [integration.py:493-498](../../tests/integration.py#L493-L498).

### 6.3 Drill 3 — removal, rejoin, replay, and contiguous history

This drill proves the difference between revocation and a ban. Alice is a manager, Bob is a manager, and the group is open. Alice sends `seq=1`, is removed, retries the old key (terminal `404`), rejoins as a plain member, and replays the old key (canonical `200`).

```bash
python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import MessagingError

provisioner = client("service", "drill3-adapter", "provision")
manager = client("service", "drill3-management", "members:write")
alice = client("human", "alice", "join leave send history")
bob = client("human", "bob", "join leave send history")
A = {"kind": "human", "sub": "alice"}
B = {"kind": "human", "sub": "bob"}
room = provisioner.provision("group", [dict(A, role="manager"), dict(B, role="manager")], admission="open")

def show(label, fn):
    try:
        value = fn()
        print(f"{label}: OK {value!r}")
    except MessagingError as error:
        print(f"{label}: HTTP {error.status} {error.code}")

before = alice.send(room, "k-pre", "before")
print("before seq", before["seq"], "id", before["id"])
show("remove alice", lambda: manager.remove_member(room, **A))       # 204
show("retry same text while removed", lambda: alice.send(room, "k-pre", "before"))   # 404
show("retry changed text while removed", lambda: alice.send(room, "k-pre", "changed"))  # 404
show("history while removed", lambda: alice.history(room))          # 404

middle = bob.send(room, "k-mid", "while away")
print("middle seq", middle["seq"])
show("rejoin alice", lambda: alice.join(room))                      # 204
print("history after=1", [m["seq"] for m in alice.history(room, after=1)])  # [2]
print("history after=0", [m["seq"] for m in alice.history(room, after=0)])  # [1, 2]

replay = alice.send(room, "k-pre", "before")
print("replay same id", replay["id"] == before["id"], "same seq", replay["seq"] == before["seq"])
show("replay changed text", lambda: alice.send(room, "k-pre", "changed"))  # 409 key_conflict
after = alice.send(room, "k-post", "after")
print("after seq", after["seq"])                                    # 3
print("ROOM", room)
PY
```

Then verify the role reset with psql. Replace `<ROOM>` with the printed UUID:

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c "
    SELECT principal, role FROM members
    WHERE app = 'demo' AND conversation = '<ROOM>'
    ORDER BY principal;"
```

Expected:

```
 human:alice | member
 human:bob   | manager
```

Alice was a manager before removal and is a plain `member` after rejoin. Bob remains the manager. The history sequence is `[1, 2, 3]` with no gap; `after=1` starts exactly at `2`. The replay returned the same `id` and `seq=1`, not a duplicate; the changed text returned `409 key_conflict`; the new key allocated `seq=3`. This is the complete revocation/rejoin contract in one drill.

**Why the removal retry warning matters.** If you now call `manager.remove_member(room, **A)` again, it returns `204` and removes Alice's new membership. That is idempotent behavior for an absent target, but it is dangerous when a client retries an old removal after a rejoin. Do not automate removal retries.

### 6.4 Drill 4 — inspect the partial index plan and the schema gate

**Part A — the index plan.** Create or reuse a group with a manager, then run. If you are starting fresh:

```bash
ROOM=$(python3 - <<'PY'
import sys
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client

provisioner = client("service", "drill4-adapter", "provision")
room = provisioner.provision("group", [
    {"kind": "human", "sub": "alice", "role": "manager"},
    {"kind": "human", "sub": "bob"},
])
print(room)
PY
)

docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c "
    SET enable_seqscan = off;
    EXPLAIN (COSTS OFF)
    SELECT 1 FROM members
    WHERE app = 'demo' AND conversation = '$ROOM'
      AND role = 'manager' AND principal <> 'human:nobody';"
```

Expected plan shape:

```
Index Only Scan using members_group_manager_lookup on members
  Index Cond: ((app = 'demo'::text) AND (conversation = '...'::uuid))
  Filter: ((principal <> 'human:nobody'::text) AND (role = 'manager'::text))
```

The exact node may be `Index Scan` rather than `Index Only Scan` depending on visibility, and the `Filter` line may show only `principal <> ...` because `role = 'manager'` is already implied by the partial index predicate. The plan must name `members_group_manager_lookup` and must not be a sequential scan. Verify the definition:

```sql
SELECT indexdef FROM pg_indexes
WHERE schemaname = 'public' AND indexname = 'members_group_manager_lookup';
```

Expected suffix: `USING btree (app, conversation, principal) WHERE (role = 'manager'::text)`. The integration test asserts this exact suffix at [integration.py:376-394](../../tests/integration.py#L376-L394).

**Part B — the startup compatibility gate.** Full suite first:

```bash
make verify
```

`make verify` runs `make check` (gofmt, `go vet`, race-enabled Go tests, SDK unit tests), builds the disposable lab, runs smoke, and executes the 29 real-PostgreSQL integration tests in about 47 seconds at `d7db8fc`. The relevant tests are `test_legacy_schema_backfill` and `test_startup_compatibility_gate` ([integration.py:305-374](../../tests/integration.py#L305-L374), [integration.py:410-444](../../tests/integration.py#L410-L444)). They run inside the disposable verifier project and allocate their own scratch databases; they do not touch your dev volume.

To watch the gate refuse a bad schema on the dev stack, insert a synthetic version `999`, observe `/readyz` and a fresh API container, then delete it:

```bash
docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c \
  "INSERT INTO schema_versions(version) VALUES (999);"

curl -s -o /dev/null -w 'healthz %{http_code}\n' "$BASE/healthz"   # 200
curl -s -o /dev/null -w 'readyz  %{http_code}\n' "$BASE/readyz"    # 503

docker compose --env-file .local/dev.env -p "$PROJECT" run --rm --no-deps api 2>&1 | tail -n 5

docker compose --env-file .local/dev.env -p "$PROJECT" exec -T db \
  psql -X -U postgres -d messaging -c \
  "DELETE FROM schema_versions WHERE version = 999;"

curl -s -o /dev/null -w 'readyz  %{http_code}\n' "$BASE/readyz"    # 200
```

The fresh `api` container should exit nonzero and log a JSON entry with `"reason":"database compatibility check failed"`, `"category":"unsupported_schema"`, and `"migration_version":999`. The running API's `/healthz` stays `200` (liveness), while `/readyz` returns `503` (dependency compatibility), matching [integration.py:446-458](../../tests/integration.py#L446-L458). Always run the `DELETE` even if you are interrupted; a leftover `999` row will keep `/readyz` unready.

**What this drill teaches.** The partial index is not a performance decoration; it is the physical shape of the last-manager guard. The compatibility gate is not a startup formality; it is what stops an F1.1 binary from serving an F0 schema and vice versa. F0 rejects v2; F1.1 rejects v1. Operators must drain, not rolling-mix, across this boundary ([membership.md:23](../decisions/membership.md#L23)).

## 7. Supervisor walkthrough Q&A

These are the questions a careful reviewer is most likely to ask Professor Xingpo Ma's walkthrough. Answer in the order: invariant, mechanism, evidence, disproof.

### Q1. Why not lock the conversation and count managers in one statement? Isn't one statement more atomic?

**Model answer.** One statement is atomic for visibility, but it has only one snapshot. Under `READ COMMITTED`, a `SELECT ... FOR UPDATE` that waits on a concurrent writer does not restart the statement with a new snapshot; `EvalPlanQual` refreshes the locked row, but it does not give the statement a new snapshot, so the `members` subquery/CTE still sees the pre-wait state. The guard can therefore be stale even though the lock is fresh. Two statements — lock first, then a new statement for membership — give the second statement a snapshot taken after the previous lock holder committed. That is the reliable way in this design to make the guard see the revocation that just won the lock.

**Disproof.** Pause `Send` after it acquires the conversation lock but before its membership statement; commit a member deletion; release `Send`. If a message commits, the two-statement claim is false. The shipped tests prove the two orderings at [integration.py:621-652](../../tests/integration.py#L621-L652).

### Q2. `READ COMMITTED` is PostgreSQL's default. Why is writing it explicitly important?

**Model answer.** Because the anomaly is configuration-sensitive. `Leave`/`RemoveMember` only lock the parent row; they do not update it, so the tuple is `HEAP_XMAX_LOCK_ONLY` and there is no new tuple version to force a serialization failure in a `REPEATABLE READ` waiter. A `Send` that started earlier could resume with its old snapshot and still see the deleted member. Explicit `READ COMMITTED` guarantees a new statement snapshot after the lock wait. It also protects `migrations.Apply`: a second migrator waiting on the advisory lock must see the first migrator's committed `schema_versions` rows and DDL, or it will replay them and fail.

**Disproof.** Run the revocation barrier with `default_transaction_isolation=repeatable read`. If a post-revocation send commits, or concurrent migrators fail with duplicate DDL, the isolation claim is false. The code sets the level at every begin, including [messages.go:36](../../internal/storage/messages.go#L36) and [migrate.go:83](../../migrations/migrate.go#L83).

### Q3. How can `History` be lock-free and still never observe a post-revocation message for a removed caller?

**Model answer.** It is one statement, so it has one MVCC snapshot. The snapshot's `xmin`/`xmax`/in-progress cut, maintained through the `ProcArray`, decides visibility by commit status at snapshot time. If the snapshot predates the revocation commit, the caller's member row is visible and later messages are invisible. If the snapshot is after the commit, the caller's member row is gone and the query returns zero rows, which becomes `404`. A `Send` serialized after revocation cannot commit at all: it takes the parent lock and sees no membership. A `Send` that committed before revocation is part of the pre-revocation prefix.

**Disproof.** Pause `History` after its snapshot, commit a removal, have a remaining member send, then release. If `History` returns the new `seq`, or returns `404` while returning rows, the snapshot argument is false. `test_in_flight_history_keeps_its_snapshot` is the exact experiment ([integration.py:730-773](../../tests/integration.py#L730-L773)).

### Q4. Why put the target principal in the body instead of the URL? Isn't a path more RESTful?

**Model answer.** The identity grammar accepts `.` and `..` as valid subjects ([identity.go:23](../../internal/identity/identity.go#L23)). A path segment containing `..` is canonicalized by Go's `ServeMux` with a `301` before the handler, so the subject can disappear; and every ingress log records it. The body keeps the URL to the conversation UUID, keeps subjects out of access logs, and lets the strict JSON validator enforce exact, case-sensitive, duplicate-free keys. `leave` goes further: it accepts no body, because the departing identity must come only from the credential.

**Disproof.** Send `POST /members/remove` with `sub=".."`; if it redirects, fails for the wrong reason, or the subject appears in a log, the boundary is incomplete. Send `"SUB"` or a duplicate `"kind"`; if it is accepted, the strict decoder is not strict. The integration and SDK tests cover both: [integration.py:895-908](../../tests/integration.py#L895-L908), [test_sdk.py:140-148](../../tests/test_sdk.py#L140-L148).

### Q5. Why does a one-person group allow exit but reject demotion?

**Model answer.** The rule is one predicate: reject iff `K_before >= 1 && K_after == 0 && M_after >= 1`. Exit deletes the target, so a one-person group has `M_after = 0` and is allowed to become empty. Demotion keeps the target as a member, so `M_after = 1`; with no other manager, `K_after = 0`, and the group would be orphaned. That is a `409`. A legacy zero-manager group has `K_before = 0`, so ordinary member exits pass; a manager is bootstrapped explicitly, and then the guard activates.

**Disproof.** A one-person manager demotion returning `204`, a one-person manager leave returning `409`, or a two-member group with one manager allowing that manager to leave would each falsify the predicate. The tests are [integration.py:817-825](../../tests/integration.py#L817-L825) and [integration.py:775-792](../../tests/integration.py#L775-L792).

### Q6. Why check membership before idempotency replay on `Send`?

**Model answer.** Replay-first creates an oracle. A removed sender retrying a committed key with the same text would get `200`; with changed text, `409 key_conflict`. Both confirm the key and the commit. Membership-first returns `404 unavailable` for every key and every text, writes nothing, and is terminal. The contract calls this out at [protocol.md:33](../contracts/protocol.md#L33); the code order is [messages.go:46-52](../../internal/storage/messages.go#L46-L52).

**Disproof.** A removed sender retries a committed key with the same text and receives `200`, or with changed text receives `409`, or an `outbox` row appears. `test_removed_sender_replay_and_open_rejoin` asserts the `404` for both texts ([integration.py:654-673](../../tests/integration.py#L654-L673)).

### Q7. Why a partial index instead of a `manager_count` column or trigger?

**Model answer.** A counter is denormalized state that can drift and must be maintained by every mutation. The partial index indexes only `role='manager'` rows on `(app, conversation, principal)`, which is exactly the guard's predicate; it needs no backfill and does not change F0 rows. The guard's two `EXISTS` lookups are cheap and the primary key covers ordinary membership. The index also turns the last-manager check into an index lookup rather than a scan of all members.

**Disproof.** `EXPLAIN` the guard query and see a sequential scan, or see the migration rewrite existing roles. Drill 4 and [integration.py:376-394](../../tests/integration.py#L376-L394) check the definition; the plan check is the live falsifier.

### Q8. What exactly does open-group rejoin promise, and what must clients not do?

**Model answer.** Revocation is not a ban. On an `admission=open` group, `join` inserts a fresh membership with the default `member` role; a previous manager role is lost. Messages are never deleted, so retained history is contiguous from `seq>=1`, and the idempotency namespace survives, so a pre-leave key replay returns the canonical message while changed text conflicts. Clients must not automatically retry `remove_member` on an uncertain failure: a late retry after a rejoin will remove the new membership, because removal of an absent target is idempotent `204`.

**Disproof.** Rejoin restores a manager role, history starts after a gap, a pre-leave key duplicates or loses its canonical `id`/`seq`, or an automatic removal retry removes the rejoined principal. The full sequence is [integration.py:654-673](../../tests/integration.py#L654-L673); the join/remove orderings are [integration.py:708-728](../../tests/integration.py#L708-L728).

## 8. What this chapter does not claim

This is a teaching chapter for F1.1, not a claim that the messaging engine is finished. The following are deliberately outside this scope:

- **Peer member-manager powers.** Only a `service` with `members:write` holds non-self management authority in F1.1. A member-manager cannot remove or demote another member. The role is stored, migrated, and protected, but peer administration is deferred ([membership.md:21](../decisions/membership.md#L21)).
- **Invitations, discovery, idempotent group provisioning.** F1.2 remains future work ([roadmap.md:8](../engineering/roadmap.md#L8), [F1.1.md:29](../handoff/F1.1.md#L29)).
- **Live revocation and push.** F2 adds sockets, outbox publication, and live revocation. F1.1's revocation guarantee is request-time: a fresh `History` call after removal is `404`; an in-flight call may finish with a pre-revocation prefix. There is no server-push invalidation yet.
- **Timing-side-channel elimination.** The anti-enumeration guarantee is status-level on non-timeout paths. Extreme row-lock contention can produce a `503` after the five-second operation deadline; the decision acknowledges this boundary ([membership.md:7](../decisions/membership.md#L7), [protocol.md:29](../contracts/protocol.md#L29)).
- **Multi-replica, crash, broker, or database-replica testing.** The verified environment is one API process and one PostgreSQL 15.16 instance in a disposable local Compose project. F3–F5 fault isolation and benchmarks are separate.
- **Zero-downtime migration.** F1.1 requires operators to drain F0 before applying v2; F0 rejects v2 and F1.1 rejects v1. The migration rolls back atomically on failure, but a backup restore can reinstate revoked memberships; operators must reconcile before reopening traffic ([membership.md:23](../decisions/membership.md#L23)).

## 9. Evidence and acceptance

The implementation and test revision for this chapter is `d7db8fc` (`d7db8fc1b89f1ef076673d56d840f185bf20dcb8`, branch `f1.1/group-lifecycle`). The verification record is [F1.1.md:3](../engineering/evidence/F1.1.md#L3):

- `make check`: exit 0; 44 top-level Go tests across six packages with `-race`, plus 9/9 Python SDK unit tests.
- `make verify`: exit 0; disposable Compose stack, smoke, 9/9 SDK unit tests, and 29/29 real-PostgreSQL integration tests in 47.345 seconds.
- Schema checksums: `001_foundation.sql` `88c049327923268c77ced5d5461c2a389e42ac01a7fa4e5283060e159b8be539` (immutable), `002_group_manager_lookup.sql` `ebb822889891befe22476d0efd9f38955a0bb5d3e8e3df3fd19647cf5b263ccb`; `MinSupportedVersion = MaxSupportedVersion = 2`.

The observed F1.1 guarantees are summarized at [F1.1.md:17-23](../engineering/evidence/F1.1.md#L17-L23): both send/revocation ordering barriers, the four concurrent last-manager pairings, the uniform last-manager matrix, the in-flight history snapshot boundary, post-removal retry and open-group rejoin, the scope/kind/body matrix, dot subjects, cross-app isolation, and the fresh/concurrent plus populated v1→v2 migrations. The historical F0 evidence remains untouched.

**Acceptance status.** Technical verification is complete at the stated scope. Owner comprehension, teach-back, and product acceptance remain pending; this chapter is the teaching material for that step, not a substitute for it.
