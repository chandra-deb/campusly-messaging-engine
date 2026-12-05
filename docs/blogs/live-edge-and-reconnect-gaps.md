# The message that arrived while the socket was reconnecting

A phone loses signal for four seconds. A message commits in that window. The sender gets `200`, the outbox row becomes a hint, and nobody is subscribed. When the phone reconnects, a naive chat server has nothing to show: the hint is gone, the socket is new, and the client has no way to ask what it missed. The message is not lost. The live view is.

F2.2 is about that gap. It adds an authenticated WebSocket edge to the messaging service, but it deliberately does **not** turn the socket into a second message store. The socket carries a seven-field wake-up signal. The body still comes from `GET /v1/conversations/{id}/messages?after=<cursor>`, authorized by the same membership rule as any other read. Everything difficult follows from that split: admission has to happen before `ready`, revocation has to reach an open socket, a stalled client has to be closed rather than buffered, and a reconnecting client has to know exactly which fetch closes the gap.

## Push a hint, pull the body

The tempting design is to push the message over the socket. It removes one round trip and makes the demo look fast. It also creates a second authorization path for message content, a second ordering authority and a second place where a disconnected client can lose data. If the socket frame is the only delivery, a reconnect has no canonical source to compare against. If the frame contains the body, every socket write now needs the same content and membership checks as `History`, and any bug in that path leaks text that the HTTP path would have denied.

F2.2 keeps the F2.1 contract: Hint v1 is exactly seven metadata fields, and Redis Pub/Sub is transient. The edge forwards the hint unchanged inside `{"type":"hint","hint":{...}}` and adds no text, sender, message ID, `client_key`, lease token or mention list. A hint says only that canonical history may have advanced. `PUBLISH` returning `0` is still a successful broker acceptance with zero current subscribers; the worker marks the row and moves on. A client that misses the hint is not behind on data, only behind on notification, and history is the recovery path.

That is also why the client must own the cursor. The server does not track which `seq` a device has rendered, because that would be a second durable state that can disagree with the client and with PostgreSQL. The client persists the highest contiguous `seq` it has applied, reconnects with a fresh credential, and fetches `after=<cursor>`. The edge never proxies bodies, so the body authorization is always the HTTP one.

## The credential in the URL

The fastest way to authenticate a WebSocket is a query string: `wss://host/v1/ws?token=...`. It is also the wrong one. Query strings end up in ingress access logs, reverse-proxy logs, browser history, `Referer` headers, crash reports and screenshots. A bearer token in a URL is a bearer token in every system that records URLs, and none of those systems was designed to hold one. An `Authorization` header at upgrade is better, but browsers do not let application JavaScript set it on a WebSocket handshake, and a subprotocol carrying a token has the same logging and compatibility problems.

F2.2 uses a bounded first frame instead. The client opens the socket, then sends exactly one text frame within **5 seconds** and **4096 bytes**:

```json
{"type":"auth","credential":"<compact JWS>","conversation_id":"<uuid>"}
```

The frame is not parsed with a permissive JSON decoder. The edge walks tokens and accepts one object with exactly the three case-sensitive string keys, no duplicate or unknown key, no `null`, no nested value and no trailing token. A binary frame, an oversized frame, non-UTF-8 bytes, a bad UUID, a second auth frame or a missed deadline closes `4408 ("invalid client frame")` or `4408 ("admission timeout")`. Gorilla's `SetReadLimit` stays at `0`, because a positive limit makes Gorilla send its own `1009`; the edge reads through `io.LimitReader(4097)` and checks UTF-8 itself, so an oversized frame is not buffered and is not drained. Compression is disabled, which removes `permessage-deflate` state and zip-bomb amplification beyond the 4096-byte bound.

The upgrade itself is guarded before any capacity is reserved. Another path is `404 {"error":"not_found"}`. Another method is `405 {"error":"method_not_allowed"}` with `Allow: GET`. Any query component, including a bare `?`, an `Authorization` header or a `Sec-WebSocket-Protocol` header is `400 {"error":"invalid_request"}`. A present `Origin` must exactly match one configured `http(s)://host[:port]` entry; multiple values, `"null"`, an empty value and a missing allowlist all fail closed with `403`. An absent `Origin` is accepted because authentication is bearer-only. `Cookie` is ignored, not rejected, because browsers attach parent-domain cookies automatically and no ambient cookie authorizes anything. Every non-upgraded response carries `Cache-Control: no-store`.

The integration test at [tests/integration.py:3239](../../tests/integration.py#L3239) exercises all of those branches over real HTTP: non-`/v1/ws` paths, `POST`, `?token=secret`, a bare `?`, `Authorization`, `Sec-WebSocket-Protocol`, unset and configured origins, `"null"`, empty and multi-value origins, oversized and binary frames, duplicate keys, extra fields, non-UUIDs, trailing garbage and post-`ready` data frames. The point is not that the parser is strict. The point is that a rejected client never reaches admission, and a socket denied at membership check #1 opens no Redis subscription at all.

## The revoked user who keeps listening

A socket server that checks membership once, at connect, has a revocation problem that no amount of close-code documentation fixes. A removed member keeps receiving hints until they disconnect. If the server checks membership before subscribing but not after, a leave can commit in the gap and the socket is authorized against a stale decision. If it checks only when enqueueing, a hint that waited behind a slow write can be delivered after the membership row is gone.

F2.2 admission is six ordered steps, implemented at [internal/edge/session.go:171-238](../../internal/edge/session.go#L171-L238):

1. Read and strictly validate the auth frame.
2. Verify the credential with `VerifyAt` and require the `history` scope.
3. PostgreSQL membership check #1.
4. Redis `SUBSCRIBE` acknowledgement, buffering any hint that arrives immediately.
5. PostgreSQL membership check #2 plus expiry and drain checks.
6. Write `{"type":"ready"}` and forward the buffered hints.

A socket denied at or before check #1 opens **zero** Redis subscriptions, so an initial denial costs no broker work and leaks no channel name; a socket revoked between the `SUBSCRIBE` and check #2 may hold one briefly and closes it before `ready`. Step 4 means no hint published after `ready` is missed: the subscription is acknowledged before the last membership check, and anything that arrives during the remaining admission work is buffered. Step 5 catches a leave or removal committed before its `READ COMMITTED` snapshot. A removal can still commit after that snapshot and before `ready` reaches the peer; the next outbound hint check or idle sweep closes `4403`. A frame already past that check may still be written; the next check closes it. Every failure before step 6 is an admission failure, not a revocation close.

After `ready`, the membership check is not a cache. Immediately before every outbound hint write, the writer runs the single lock-free statement:

```sql
SELECT EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3)
```

against primary PostgreSQL. A hint that waited behind a slow write therefore cannot bypass a revocation. An idle socket is swept on the same predicate every **15 seconds**, anchored to `lastCheckStartedAt.Add(15s)` rather than to the return of a write, so a 9.9-second write cannot stretch the window to 24.9 seconds. A false result closes `4403 ("not authorized")`; a database error or timeout fails closed with `4503 ("unavailable")` and drops the hint. Expiry closes `4401 ("authentication failed")` where writable and does not increment the revocation counter.

Direct and group **members** are both authorized, because `History` grants both. A direct room is not a denial class. Non-members of either kind, missing rooms, cross-app rooms and credentials without `history` all receive the same `4403`, so the close status does not become an existence oracle. A credential minted for another app fails JWT verification and receives `4401`, matching HTTP `401`.

Roles do not gate delivery. A `manager` demoted to `member` keeps the socket, because the socket grants no send or history authority beyond membership. That sounds permissive until you ask what the socket can do: it can receive metadata-only hints for a room the principal still belongs to. The demotion removed no read access, so closing the socket would be theater. An open-group leave followed by a rejoin is new membership, not a ban, and the same rule applies.

The residual window is honest. Under schema v4, `members` has no incarnation or version, so a leave and a rejoin that both commit between two checks are unobservable. The edge sees current membership and cannot tell that the principal was briefly absent. The pre-write check and the write are separate operations too: a removal committing after the check's snapshot but before `WriteMessage` can still allow that one already-authorized frame; the next check or sweep closes. Closing either window needs a membership change feed or an incarnation column, and F2.2 does not pretend otherwise. A malformed Hint, or a valid Hint for another app or room published on a conversation channel, also fails closed for every subscriber of that conversation with `4503`; the publisher ACL is the trust boundary. And 128 unauthenticated pending admissions can hold the pending cap for the five-second admission window, producing `4429` and then `503`; ingress rate limiting is assumed. The test at [tests/integration.py:3387](../../tests/integration.py#L3387) proves the revocation cases: under a 60-second revalidation interval, removed and departed members stayed subscribed while idle and were closed `4403` on the next send before any hint frame; under a 400-millisecond interval, an idle victim was closed by the sweep with no new message. Separately, [tests/integration.py:3172-3187](../../tests/integration.py#L3172-L3187) confirms that demoting a manager to `member` kept the live group socket open and delivered the next hint.

Expiry uses `effectiveExpiry = exp + identity.ClockLeeway` (`5s`), the same acceptance window as HTTP. A credential inside the grace can connect for the remainder of that grace; at equality it is expired. Using raw `exp` would flap a clock-skewed client that HTTP still accepts. The independent expiry timer closes `4401` without counting a revocation, and the write deadline is clamped by the earlier of `WS_WRITE_TIMEOUT`, `effectiveExpiry` and the drain deadline. The test at [tests/integration.py:3490](../../tests/integration.py#L3490) uses a two-second token and observes the close after the grace with `messaging_ws_revocation_closes_total == 0`.

## The off-by-one that strands seq 11

Reconnect is where most chat implementations quietly lose a message. The client has applied `seq=10`, reconnects, and asks for `after=10`. The server returns `[]` because the next message has not committed yet. Then `seq=11` commits and its hint arrives. A catch-up loop that only continues while the page is full stops here. A loop that retries only when `hint.seq > cursor + 1` also stops here, because `11 > 11` is false. `seq=11` sits in the buffer until an unrelated later hint happens to trigger another fetch.

The rule is **`hint.seq > cursor`**, never `hint.seq > cursor + 1`, because `after` is exclusive. `11 > 10` must trigger another fetch even though the previous page was empty. A hint at or below `cursor` is already applied and causes no HTTP request. The catch-up loop is:

- subscribe and wait for `ready`;
- buffer every hint;
- page `after=cursor` while `len(page) == limit` **or** `maxBufferedHintSeq > cursor`;
- apply only messages whose `seq == cursor + 1`, advancing the cursor contiguously;
- stop when `len(page) < limit` and no buffered hint is above the cursor.

The Python `RoomSyncer` implements that loop at [sdk/python/messaging.py:920-960](../../sdk/python/messaging.py#L920-L960), with a retry bound so a permanently missing sequence becomes a `SyncGapError` instead of an infinite spin. The integration test at [tests/integration.py:3490](../../tests/integration.py#L3490) creates the real gap: a short-TTL token expires with `4401`, `seq=2` commits and its outbox hint publishes while the socket is disconnected, and after token renewal `RoomSyncer` reconnects, fetches `seq=2` from HTTP, and then receives `seq=3` live for the verified order `[1, 2, 3]`. Separately, [tests/integration.py:3464-3486](../../tests/integration.py#L3464-L3486) exercises open-group leave and rejoin: the member misses `seq=1` while away, rejoins, catches up `seq=1` via HTTP, and receives `seq=2` live for `[1, 2]`.

Duplicate and out-of-order hints are expected, not anomalies. `Hint.event_id` is the outbox row identity and deduplicates hints only; it is stable across republication and is never a message identity. `Message.seq` is the only order, and HTTP history carries `Message.id`, not `outbox.id`. The edge suppresses duplicates per socket with a bounded 256-entry `event_id` FIFO ring before enqueueing, but the client still deduplicates across reconnects, cache eviction and devices. In the test at [tests/integration.py:3555](../../tests/integration.py#L3555), duplicate `seq=1` followed by `seq=2` produces exactly two frames, and hints `seq=3` then `seq=2` on a fresh `RoomSyncer` still produce contiguous HTTP catch-up `[1, 2, 3]`.

## The sender's own ACK can arrive after its hint

There is a subtler duplicate. A sender calls `POST /messages`, the server commits `seq=6`, the outbox worker publishes the hint, and the socket delivers it before the HTTP response reaches the sender. The sender's client now has the message twice: once from the live hint path and once from the ACK it was waiting for. If it blindly appends the ACK, the conversation shows a duplicate. If it blindly advances its cursor to `seq=6`, it can skip a concurrent `seq=5` that belongs to another sender.

F2.2's client rule is small but load-bearing:

- if the ACK `seq <= cursor`, ignore it; the hint or a rendered page already delivered it;
- if `seq == cursor + 1`, advance the cursor to `seq`;
- if `seq > cursor + 1`, buffer the ACK message and fetch `after=cursor` first, because another sender may own the missing sequence.

`RoomSyncer.record_sent_message` implements that at [sdk/python/messaging.py:1044-1062](../../sdk/python/messaging.py#L1044-L1062), and `_commit_one` calls `on_message` **before** advancing the cursor or popping a buffered ACK at [sdk/python/messaging.py:1009-1040](../../sdk/python/messaging.py#L1009-L1040). The ordering matters: if the callback raises, the cursor has not moved and the message is not lost. A reentrancy guard rejects a callback that calls back into the syncer.

The integration test at [tests/integration.py:3555](../../tests/integration.py#L3555) forces the race. It holds a sender's HTTP ACK for `seq=4` on a background thread until the live hint advances `syncer.cursor` to `4`; the delayed `record_sent_message(m4)` returns `False` without duplicating. It then commits a concurrent `seq=5` and a self `seq=6`; `record_sent_message(m6)` fetches the missing `seq=5` before advancing to `6`, yielding `[1, 2, 3, 4, 5, 6]` with six unique IDs.

## The stalled phone and the 64 KiB wall

A mobile client on a bad network stops reading. The server keeps writing hints into a per-connection buffer. If that buffer is unbounded, one stalled phone can consume megabytes; a few thousand can take down the process. If the server silently drops the oldest hint, the client cannot tell quiet from loss: it sees a gap-free stream that is missing events and never knows to resync.

F2.2 bounds both axes. Each socket holds at most **256 queued hints or 64 KiB of serialized outbound frame bytes**, whichever is reached first, with the **in-flight frame counted against both bounds**. The write deadline is **10 seconds**, further clamped by `effectiveExpiry` and the drain deadline. Overflow discards the queue, closes the Redis subscription and, after any in-flight write returns, attempts `4409 ("slow consumer; resync history")`; a peer that cannot drain within the deadline is closed at the TCP level. A hint write timeout is counted as a slow-consumer close but ends at the transport layer; only overflow attempts an application `4409` frame. Neither path silently drops the oldest hint, because both require history resync. The queue implementation is at [internal/edge/session.go:348-389](../../internal/edge/session.go#L348-L389), and the overflow path is at [internal/edge/session.go:397-461](../../internal/edge/session.go#L397-L461).

The process bounds are separate. At most **1,000** sockets including pending and ready, at most **128** pending admissions, and a **32-slot** over-capacity path that upgrades and immediately closes with `4429 ("connection limit reached")`. Once those 32 slots are saturated, the upgrade is refused before the handshake with HTTP `503 {"error":"service_unavailable"}`. All of these count as admission failures, not revocation closes.

The test at [tests/integration.py:3660](../../tests/integration.py#L3660) sets `WS_MAX_CONNECTIONS=2`, `WS_MAX_QUEUE_HINTS=2`, `WS_MAX_QUEUE_BYTES=512` and `WS_WRITE_TIMEOUT=400ms`. A third concurrent socket closes `4429`; after releasing a slot, flooding a stalled reader with `SO_RCVBUF=4096` triggers bounded eviction (`messaging_ws_slow_consumer_closes_total >= 1`, close `4409` or a transport drop); a fresh `RoomSyncer` recovers all five canonical messages `[1..5]` through HTTP. The test demonstrates boundedness, not the probability that a real phone stalls.

## The broker identity has no write authority

The edge could reuse the worker's Redis credentials. It deliberately does not. The worker needs `+publish`; the edge needs `+subscribe` and nothing else. Sharing the worker identity would mean a compromised or buggy edge could publish hints into any room the worker can reach.

The Compose lab defines a separate read-only user at [compose.yaml:28-60](../../compose.yaml#L28-L60):

```
user edge on ><secret> resetchannels &messaging:v1:app:demo:conv:* -@all +ping +subscribe +unsubscribe
```

No `+publish`, no channel authority outside the app-scoped pattern. The subscriber is a zero-dependency stdlib RESP2 client on a dedicated, non-pooled connection. It requires exact bounded `["subscribe", channel, 1]`, `["message", channel, payload]`, `["unsubscribe", channel, 0]` and `["pong", nonce]` tuples, rejects mismatched channels, nested replies, oversized frames and malformed Hint v1, and maps `NOPERM`/`NOAUTH`/`WRONGPASS` to sanitized failures.

The keepalive is not a TCP keepalive. In RESP2 subscribed mode, `PING <nonce>` is answered by `["pong", <nonce>]`, not `+PONG`; an independent timer sends the nonce and requires the matching reply. A live TCP connection with a dead Redis application path is therefore detected. Unexpected stream loss closes the socket `4503 ("unavailable")` where writable before the client reconnects and catches up through history. The implementation is at [internal/broker/pubsub.go:157-284](../../internal/broker/pubsub.go#L157-L284).

`/readyz` is singleflight-coalesced with a `1s` bound and checks schema v4 plus `SUBSCRIBE`/`UNSUBSCRIBE` acknowledgements on the nil-UUID canary channel `messaging:v1:app:<app>:conv:00000000-0000-0000-0000-000000000000`. The canary matches the ACL and never collides with a generated room. `/healthz` is liveness only. The HTTP API's readiness stays Redis-free.

The test at [tests/integration.py:3745](../../tests/integration.py#L3745) proves the separation. The `edge` user succeeds on `PING` and `SUBSCRIBE messaging:v1:app:demo:conv:*` but fails `NOPERM` on `PUBLISH` and on `app:other`. An edge configured with the worker's credentials stays `200 /healthz` but reports `503 /readyz` because the canary subscription fails. Stopping Redis closes active sockets (`4503` or a drop), increments `messaging_ws_subscribe_errors_total`, flips edge `/readyz` to `503`, and leaves the API at `200 /readyz` accepting sends and serving history. Restarting Redis restores edge readiness and lets `RoomSyncer` catch up.

## Shutdown is a close code, not a hang

A deploy that just kills the process leaves clients guessing between "restart" and "network failure". F2.2 drains. On shutdown the edge flips `/readyz` to unready, seals admission, stops the WS listener, signals pending and ready sockets, finishes or closes bounded in-flight writes, sends `1012 ("service restart")` where writable, discards queued hints, force-closes stragglers at the `10s` cutoff, records `messaging_ws_drain_seconds`, and shuts the operations listener down last so the gauge stays observable. Compose allows `15s`, covering the `10s` drain plus a `2s` operations margin.

The test at [tests/integration.py:3745](../../tests/integration.py#L3745) runs `docker stop -t 15`, observes the `1012 ("service restart")` close, the `edge_drain` log line, exit status `0`, and zero leaked secrets, IDs, bodies or tokens. A client treats `1012` as retryable with backoff, not as a terminal authorization failure.

## What F2.2 does not solve

It does not put bodies or sends on the socket. It does not multiplex multiple rooms over one socket: one socket is one `(app, conversation)` subscription. It does not add device eviction or a multi-socket policy. It does not aggregate per-room subscriptions; a room with N sockets creates N Redis subscriptions and N hint copies, and the fanout cost is left to F3/F4. It does not terminate TLS inside the edge; the lab exposes plaintext `ws://` on loopback and assumes a trusted ingress. It does not measure revocation p99, throughput, tail latency or recovery duration.

It also does not make a hint a delivery guarantee. A hint is a wake-up signal. A client that receives one fetches history and deduplicates by `event_id`. A client that misses one reconnects and fetches from its cursor. The canonical order is always PostgreSQL `messages(seq)`. The edge adds liveness, not truth.

## Reproduce and read

```bash
export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
make check
make verify
```

At `b506005`, `make check` plus a 10× race stress passed 157 top-level Go tests across nine packages under `-race` (including 28 in `internal/edge` and 17 in `internal/broker`) and 63/63 Python SDK tests in 7.588s. `make verify` passed smoke (`PASS agent send and human history`, `PASS outbox worker publish`, `PASS edge live hint and history sync`) and 66/66 real-PostgreSQL + real-Redis + real-edge integration tests in 283.766s (59 baseline + 7 new `LiveEdgeIntegrationTest`). At `23619e1`, the hardened gate passed 67/67 integration tests in 434.327s, including a real-Redis subscribed-mode keepalive and client-heartbeat test. The environment, exact counts and observed outcomes are in [F2.2 evidence](../engineering/evidence/F2.2.md).

Read [internal/edge/session.go:171-238](../../internal/edge/session.go#L171-L238) for the six-step admission, 348–389 for the queue bounds, 397–461 for dedup and overflow, and 507–632 for the dispatch check, idle sweep and expiry state machine. Read [internal/edge/server.go:110-132](../../internal/edge/server.go#L110-L132) for the pre-upgrade guards and 243–309 for drain. Read [internal/broker/pubsub.go:157-320](../../internal/broker/pubsub.go#L157-L320) for the dedicated subscription, keepalive and canary. Read [sdk/python/messaging.py:641-734](../../sdk/python/messaging.py#L641-L734) for `LiveSubscription`, 920–960 for catch-up, and 1009–1062 for callback ordering and the sender-ACK rules.

The design rationale is in the [live transport decision](../decisions/live-transport.md), the wire contract is in [protocol.md](../contracts/protocol.md), the operational handoff is [F2.2.md](../handoff/F2.2.md), and the full argument is in [the living report](../reports/standalone-messaging.md). The next boundary, F3, is measurement: this essay establishes that the socket can wake the right reader and that the reader can recover what it missed, not that the path is fast.
