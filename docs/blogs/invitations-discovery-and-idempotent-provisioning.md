# Invitations, discovery and the ghost room

A retry creates a second group. An invitation expires while its acceptance waits for a lock. A revocation returns success but leaves the member inside. A public listing quietly reports how busy each room is. None of these is a dramatic failure; each is a small disagreement about where a fact lives. F1.2 is four answers to those disagreements.

## The ghost room

A service creates a group with a `client_key`, then loses the response. It retries. The API is supposed to return the first group, not create a second one. The obvious design is a separate `provision_keys(key PRIMARY KEY, conversation_id)` table. The first request inserts the key, creates the conversation, seeds the members and commits. The retry finds the key and returns its conversation. Simple, until one of those steps fails.

A separate key table is not automatically wrong, but it creates a second row that must agree with the room. If the key commits in its own transaction, a crash or a later seed failure leaves a key pointing at nothing. If the key is written after the room, a crash leaves a room that no retry can find. If both are written in one transaction, a constraint conflict can still fire after the room row was inserted, and only the rollback keeps the pair consistent. The result of a missed window is a ghost room: a key that promises a conversation which does not exist, or a conversation that no key can recover.

F1.2 removes the second row. The key lives on `conversations` itself. Migration 003 adds `provision_creator`, `client_key` and `provision_hash`, with a check that all three are present only on a group, the creator matches a service principal, the key matches the allowed pattern, and the hash is 64 lowercase hex characters. A partial unique index covers `(app, provision_creator, client_key)` where `client_key IS NOT NULL`.

The insert is one statement: `INSERT ... ON CONFLICT (app, provision_creator, client_key) WHERE client_key IS NOT NULL DO NOTHING RETURNING id`. If it returns no row, a second statement reads the winner's ID and hash. That second statement is not redundant. Under `READ COMMITTED`, the conflicting insert may have committed after the first statement took its snapshot, so the follow-up read gets a fresh view of the winner. The group row and its members are then written in the same transaction; a seed failure rolls all of it back, leaving no key behind.

The hash is what makes the key safe to compare. It is the SHA-256 of compact UTF-8 JSON:

```text
["group-provision-v1","group",visibility,admission,[[kind,sub,role],...]]
```

Members are sorted bytewise by `(kind, sub)`, and an omitted role becomes `"member"` before hashing. Reordered members and an omitted versus explicit `"member"` role therefore produce the same fingerprint. A changed visibility, admission, member or role produces `409 key_conflict`. Without the hash, a service could reuse a key with a different payload and receive a room it did not ask for. With it, the key means one exact request.

The last property is the one that is easy to lose later. An identical retry returns `200 {"id": ...}` without reading or mutating current `members`. It does not care that people have since joined, left or been promoted. A provisioning key is a promise about the request, not a claim about the room's current membership. If replay consulted `members`, a legitimate retry after any membership change would either conflict or silently return a room that no longer matches the original request.

A `client_key` on a direct conversation is rejected before the canonical pair lookup; direct pairs stay canonical and fixed. A keyless group call still allocates a new group every time, which is the F0/F1.1 behavior and the right default for callers that have not opted into recovery.

The keyed-provisioning tests are in [tests/integration.py](../../tests/integration.py) at lines 1103, 1185 and 1198: replay and conflicts, concurrent creates, and a rollback during member seeding. If an identical retry returns a different ID, reads current members, or a failed seed leaves a keyed row behind, the claim is false.

## The invitation that outlived its lock

An invitation has a deadline. The deadline is only meaningful if it is compared at the moment the decision is made. Suppose Bob accepts a four-second invitation while another transaction holds the conversation row lock. Bob's transaction starts, queues on the lock, and waits. By the time the lock is released, PostgreSQL's clock has passed `expires_at`.

If acceptance asks `now()`, PostgreSQL answers with the transaction start time, which is before the wait. The invitation looks live. Bob is inserted into `members` and the invitation is marked accepted after its deadline. The check was correct about the time the transaction began and wrong about the time the decision happened.

`statement_timestamp()` is the start of the current statement, not the start of the transaction. F1.2 locks the conversation in one statement, then reads the invitation and computes `expires_at > statement_timestamp()` in a later statement, after the lock wait. Acceptance does not trust a client clock, and it does not trust the pre-lock transaction clock. It trusts the database clock at the point where the row is available.

The update repeats the condition with the captured post-lock time, so a concurrent change cannot slip between the read and the write. The table also carries a check that makes the bad state unrepresentable: `status <> 'accepted' OR expires_at > resolved_at`. An accepted invitation whose resolution time equals or exceeds its expiry cannot be stored. The test probes the exact boundary by rolling back three updates: `expires_at - 1 microsecond` is accepted, exact equality raises `check_violation` (`23514`), and `+1 microsecond` also raises it. The gap is one microsecond because that is the storage resolution; there is no representable time between `expires_at - 1µs` and `expires_at`.

Expiry is lazy elsewhere. Listing endpoints return only `pending` rows whose `expires_at > statement_timestamp()`, and those reads do not write. Revoking or re-inviting an overdue row transitions it to `expired` in the same transaction that needs the row. A read should not mutate state just because someone looked, but a write that depends on liveness must resolve it first.

The lock-order test is in [tests/integration.py](../../tests/integration.py) at line 1743. It holds the conversation row, confirms from `pg_stat_activity` that the accept is already blocked while the invitation is still live, sleeps until PostgreSQL's clock crosses `expires_at`, releases the gate, and observes `404 unavailable` with zero membership. If an acceptance ever commits after that boundary, the expiry claim is false.

## Revoking what was already accepted

An invitation and a membership are different resources. A pending invitation says "not yet a member." An accepted invitation says "the admission happened." Revocation can cancel the first; it cannot undo the second.

That distinction is why revoking an accepted invitation returns `409 invite_accepted` rather than an idempotent `204`. A `204` would tell the manager that the invitation is gone and the person has no access, while Bob remains in `members`. An idempotent success is appropriate for `revoked`, `declined`, `expired` and `superseded`, because none of those states produced a member. It is not appropriate for `accepted`, because the state that must be changed is membership, not the invitation. Removing a member is a different operation with a different authority (`members:write`) and a different route.

The race has exactly two outcomes. If accept commits first, revoke blocks on the conversation row, reads `accepted`, and returns `409`; Bob is a member. If revoke commits first, accept reads `revoked`, returns `404`, and Bob is not a member. There is no interleaving in which the invitation says "revoked" and the membership exists, or the invitation says "accepted" but the membership was never written. The accept/revoke orderings are in [tests/integration.py](../../tests/integration.py) at line 1626 and run through a real PostgreSQL gate.

The route is nested for the same reason. A manager revokes through `POST /v1/conversations/{id}/invitations/{invite_id}/revoke`, not a top-level `POST /v1/invitations/{invite_id}/revoke`. The query binds `(app, conversation, id)`. A service holding `invites:write` must name the room it believes the invitation belongs to; an invite ID from another room with the wrong room in the path returns `404` instead of touching the invitation. This is not a substitute for app-scope trust—a service that deliberately names both IDs can still act within its app—but it makes the room part of the authorization predicate. An invitation ID alone is not enough to reach across rooms, and a mistaken ID fails closed. Accept and decline are top-level because the invitee is bound by the credential, not by a management route.

If revocation of an accepted invitation ever returns `204`, or if revoking through the wrong room ever changes that invitation, the claim is false.

## What a public room may say

Discovery looks like a listing problem and is really a disclosure problem. The tempting query is `SELECT * FROM conversations WHERE visibility = 'public'`. It leaks `last_seq`, which is not message text but is still an activity signal: it reveals how much traffic a room has carried and whether it is active. It leaks members and counts, which are private even in a public room. It also invites a later developer to join `messages` "just for a preview."

F1.2 returns five fields: `id`, `kind="group"`, `visibility="public"`, `admission` and `created_at`. No `last_seq`, no members, no message history. Visibility controls listing; admission controls joining. A `public/managed` room is visible and still invitation-only. Discovering it grants no `history` or `send` access, and `POST /join` still returns `404`. A `public/open` room is visible and joinable, but its history still requires membership and the `history` scope. A listing is a directory entry, not an access token.

Pagination has its own trap. `LIMIT/OFFSET` shifts when rows are inserted: a page walk can return the same room twice or skip one as the offset moves underneath it. A keyset on `created_at` alone is also wrong here. Migration 003 backfills every existing conversation with the migration transaction's `now()`, so many rows share an identical timestamp. A cursor rounded to RFC 3339 seconds makes ties worse by collapsing rows created in the same second.

F1.2 orders by `created_at DESC, id DESC` and compares the pair with a row comparison: `(created_at, id) < ($2::timestamptz, $3::uuid)`. The cursor is unpadded base64url JSON containing a version, a microsecond epoch timestamp and the last UUID. The UUID breaks ties deterministically. A `limit=1` walk visits equal backfilled timestamps in order and round-trips rows separated by exactly one microsecond without a duplicate or a gap. The cursor also carries the admission filter; reusing it with a different filter returns `400` rather than producing a page from a different query. Decoding rejects duplicate keys, unknown fields, malformed base64, a mismatched filter and out-of-range times before the database is touched.

Discovery is one lock-free `READ COMMITTED` statement, so it does not block a send or wait behind a conversation lock. A multi-page walk is a sequence of statement snapshots, not one long snapshot; rows inserted after the first page are newer than its cursor and do not appear later in that walk. That is a property to document, not a hidden consistency claim.

The discovery tests are in [tests/integration.py](../../tests/integration.py) at lines 1231, 1279 and 1305. If a listing contains `last_seq`, a member, a private group, a direct pair or a duplicate across a one-microsecond boundary, the claim is false.

## What the four answers share

The provisioning key lives on the row that owns the room. The invitation deadline is read where the row lock is held. The revocation conflict is reported instead of hidden because the state it would hide is membership. The discovery cursor is a total order rather than an offset. In each case the fix is not a more elaborate query; it is putting the fact where the decision is made.

The reproduction is the same as the rest of the milestone:

```bash
make check
make verify
```

`make check` runs the Go suites under `-race` and the Python SDK tests. `make verify` adds the disposable Compose stack, smoke and the real-PostgreSQL integration suite, including the 23 F1.2 tests. The environment, exact counts and observed outcomes are in [F1.2 evidence](../engineering/evidence/F1.2.md). The invariants are in the [invitations decision](../decisions/invitations-discovery.md), the wire contract is in [protocol.md](../contracts/protocol.md), and the full argument is in [the living report](../reports/standalone-messaging.md).

The code to read alongside this essay is [internal/storage/conversations.go](../../internal/storage/conversations.go) at lines 128 and 190 for the canonical fingerprint and the keyed insert with its follow-up read, [migrations/003_invitations_discovery_provisioning.sql](../../migrations/003_invitations_discovery_provisioning.sql) at lines 1–19 and 29–52 for the schema, [internal/storage/invitations.go](../../internal/storage/invitations.go) at lines 158, 209 and 241 for revocation, the unlocked invitee-bound pre-read and the post-lock liveness read, and [internal/storage/discovery.go](../../internal/storage/discovery.go) at line 118 for the discovery statement. The outer `Cache-Control: no-store` is set in [internal/httpapi/api.go](../../internal/httpapi/api.go) at line 169, before routing, so canonical redirects cannot bypass it.
