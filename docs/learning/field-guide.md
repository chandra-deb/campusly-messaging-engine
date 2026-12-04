# Reading the field guide

## Chapter Index

- **Chapter 0: Foundation** — [this guide](#chapter-0-foundation)
- **Chapter 1: Group Lifecycle, Revocation & Lock Ordering** — [01-group-lifecycle-and-revocation.md](01-group-lifecycle-and-revocation.md)
- **Chapter 2: Invitations, Discovery & Idempotent Provisioning** — [02-invitations-discovery-and-idempotent-provisioning.md](02-invitations-discovery-and-idempotent-provisioning.md)

## Chapter 0: Foundation

Begin with scripts/smoke.py. Follow send from SDK request through HTTP authorization into internal/storage/messages.go and migration 001. Draw the transaction boundary and locate the first point at which a response is safe. Then follow a retry through the same code. Run make verify in a disposable local lab and explain why deleting a client's local response cannot create an additional message when that client keeps its key.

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
