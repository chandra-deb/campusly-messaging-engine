# Chapter 4 — The Edge That Never Held the Message

> **Field guide, Chapter 4.** Prerequisite: [Chapter 3, the outbox and Redis-hint chapter](03-outbox-worker-and-redis-hints.md), and the earlier [group-lifecycle](01-group-lifecycle-and-revocation.md) and [invitation](02-invitations-discovery-and-idempotent-provisioning.md) chapters. This chapter reads the F2.2 implementation at verified revision `b506005` (`b506005db25135955224db09e5e83abc0c500b3b`) on branch `f2.2/live-transport`, which was branched from `main` at `2c9b08e` (`f2.1-verified`); test and documentation hardening is at `23619e1` (`23619e1dba6eaf3277fda06e67e4cd95357d8f0a`). Every source and test `file:line` reference was checked against the tree at `b506005`; raw verification excerpts (`check-b506005.txt`, `integration-b506005.txt`) were recorded unchanged at `6cd5db6` (`6cd5db6fafddc71f17f7c05bcc3beda2e621747e`), with hardened-gate excerpts `check-23619e1.txt`/`integration-23619e1.txt`, and a prose typo in `F2.2.md` (`8/4`→`12/4` edge pool default) was corrected at `6c520e9`.
>
> **Status.** F2.2 is **VERIFIED locally within the bounded disposable-lab scope** described in [F2.2.md](../engineering/evidence/F2.2.md), **owner accepted on 5 December 2026**, and **merged to local `main` at `0c43aec`**; the annotated `f2.2-verified` tag points at the final evidence/handoff baseline. The chapter is teaching material for that review, not a substitute for it. The verified code revision is `b506005`; test and documentation hardening is `23619e1`; raw evidence logs were recorded at `6cd5db6` (with the `F2.2.md` `12/4` pool-default prose fix at `6c520e9`). The local merge is `0c43aec`; the annotated `f2.2-verified` tag points at the final evidence/handoff baseline.
>
> **Companion documents.** [F2.2 local verification evidence](../engineering/evidence/F2.2.md), [F2.2 handoff](../handoff/F2.2.md), [the reconnect-gap blog](../blogs/live-edge-and-reconnect-gaps.md), [the living technical report](../reports/standalone-messaging.md), [the live-transport decision](../decisions/live-transport.md), and [the protocol contract](../contracts/protocol.md).

## 1. The story: a socket is not a session

At `14:02:10` a browser opened a WebSocket with the credential in the URL:

```text
GET /v1/ws?token=eyJhbGciOiJFZERTQSIsImtpZCI6ImRldi0xIn0... HTTP/1.1
```

The upgrade succeeded. The token was now in the ingress access log, the browser history, the proxy cache, and any `Referer` the page would later send. A screenshot of a dashboard was enough to leak a live credential. Worse, the page also carried a session cookie, so an attacker-controlled origin could open the same socket in the victim's browser and read every hint the victim was entitled to read. That is cross-site WebSocket hijacking (CSWSH): the browser attaches ambient credentials to an origin it does not trust, and the server treats the connection as the user.

At `14:02:11` a manager removed a member from a private group. The database row was gone. The member's socket was still open. The edge had checked membership once, at admission, and had no reason to ask again. The next message in that room produced a hint to a principal who was no longer a member. The removal was durable; the socket was a stale cache of an authorization decision.

At `14:02:12` a message committed while a new subscriber was mid-admission. If the edge sent `ready` before subscribing to Redis, the hint published in that window was lost until the client polled history. If it subscribed before the check but never rechecked afterward, a principal removed during the subscription could still receive a post-removal hint. The window was small, but it was exactly the window an adversarial test would aim at.

At `14:02:13` a phone on a train read one frame every few seconds. The edge kept encoding hints into a queue. The queue grew until the process ran out of memory, taking every other socket with it. The client had no way to distinguish "the room is quiet" from "the edge dropped your hints."

At `14:02:14` Redis was still accepting TCP connections, but its Pub/Sub application path was dead. The edge's socket looked healthy. No hints arrived. A TCP keepalive would have reported success; only an application-level round trip could tell the truth.

At `14:02:15` a deploy sent `SIGTERM`. The edge had to stop admitting, tell every live client to reconnect, finish the writes it could finish, and exit inside the Compose grace period without leaking a credential, a room ID, or a message body into a log.

At `14:02:16` the client reconnected. Its own send had returned an HTTP acknowledgement for `seq=4` after the live hint for `seq=4` had already arrived. A naive client would apply the message twice or, worse, advance its cursor over a missing `seq=3`. A hint is not an acknowledgement, and an acknowledgement is not a hint.

These seven scenes are the chapter. Every boundary in F2.2 exists because one of them is a real failure mode, not a hypothetical. The design is recorded in [live-transport.md:5-110](../decisions/live-transport.md#L5-L110), the client and server wire contract in [protocol.md:121-195](../contracts/protocol.md#L121-L195), and the verified behavior in [F2.2.md:19-38](../engineering/evidence/F2.2.md#L19-L38).

The chapter has eight acts:

| Act | Question | Boundary |
| --- | --- | --- |
| I | How does a socket prove who it is without putting a secret in a URL? | First-frame `auth` over TLS, exact `Origin`, ignored `Cookie`, fixed close codes |
| II | What does the socket actually carry? | Metadata-only Hint v1; HTTP history remains the sole body path |
| III | When is a subscriber actually admitted? | Six-step admission: `IsMember` #1, `SUBSCRIBE` ACK plus buffering, `IsMember` #2, `ready`, `activate` |
| IV | Who is still allowed after `ready`? | Per-dispatch `IsMember`, 15-second anchored idle sweep, `effectiveExpiry`, `4401` versus `4403` |
| V | What stops one slow client from killing the edge? | One reader, one writer, in-flight-inclusive `256`/`64 KiB` queue, `10s` write deadline, `4409`, `256`-entry dedup ring |
| VI | How does the edge know Redis is alive, and what may it do there? | Dedicated non-pooled RESP2 connection, subscribed-mode `PING` nonce, nil-UUID canary, read-only `edge` ACL |
| VII | How does a deploy end without a message flood or a hung process? | Bounded `1012` drain, forced close, operations listener last, `15s` Compose grace |
| VIII | How does a client recover what it missed? | `RoomSyncer` catch-up, callback-before-cursor, hint-before-ACK, equal-jitter reconnect |

The naive design and its cost:

| Naive choice | What fails | F2.2 boundary |
| --- | --- | --- |
| Credential in the query string | The token is logged, cached, and replayed; CSWSH via ambient cookies | First-frame `auth`; no query, `Authorization`, or subprotocol; exact `Origin`; `Cookie` ignored |
| Authenticate once, then trust the socket forever | A removed member keeps receiving hints | Per-dispatch `IsMember` plus an idle sweep, with `4403` |
| Send message bodies over the socket | A second content-authorization path, a second history, and a leak surface | Hint only; bodies come from authorized HTTP `History` |
| Subscribe after `ready` | Hints published during admission are lost | `SUBSCRIBE` ACK before `ready`; buffer from the ACK onward |
| Subscribe before the last membership check | A removed principal can receive a post-removal hint | `IsMember` #2 after `SUBSCRIBE`, before `ready` |
| Unbounded per-socket queue | One slow client exhausts memory | `256` hints or `64 KiB`, whichever first; `4409` |
| Trust TCP keepalive for Redis | A half-open Pub/Sub connection looks healthy | Subscribed-mode `PING`/`["pong", nonce]` |
| A generic Redis user with `+publish` | A compromised edge can forge hints | `edge` user: `-@all +ping +subscribe +unsubscribe` |
| Close sockets without a code | Clients cannot distinguish a deploy from a policy denial | `1012` for drain; fixed reasons for every application code |

## 2. Act I — Authentication is a frame, not a URL

### 2.1 The URL is the wrong envelope

A WebSocket URL is still an HTTP URL. Browsers put it in history, reverse proxies log the request line, and a page can copy it into a `Referer`. A bearer token in `?token=` is therefore a credential in a place designed to be observed. An `Authorization` header would be better, but browser WebSocket clients cannot set arbitrary headers, so a browser client would be pushed back toward cookies. Cookies are worse: they are ambient, attached by origin, and invisible to the JavaScript that opens the socket.

F2.2 removes all three. The only route is `GET /v1/ws` ([server.go:110-132](../../internal/edge/server.go#L110-L132)). Before reserving any admission capacity, the handler rejects:

- any other path with `404 {"error":"not_found"}`;
- a non-`GET` method with `405 {"error":"method_not_allowed"}` and `Allow: GET`;
- any query component, including a bare trailing `?` (`r.URL.RawQuery != "" || r.URL.ForceQuery`), an `Authorization` header, or a `Sec-WebSocket-Protocol` header with `400 {"error":"invalid_request"}` ([server.go:119-121](../../internal/edge/server.go#L119-L121));
- a present `Origin` that is not exactly one configured allowlist entry with `403 {"error":"forbidden"}` ([server.go:122-123](../../internal/edge/server.go#L122-L123), [server.go:134-145](../../internal/edge/server.go#L134-L145)).

Every non-upgraded response carries `Cache-Control: no-store` ([server.go:112](../../internal/edge/server.go#L112)). The SDK deliberately preserves a bare `?` in the handshake URL so the edge, not the client library, makes the rejection decision ([messaging.py:233-238](../../sdk/python/messaging.py#L233-L238)).

The credential travels in exactly one text frame, within five seconds of the upgrade:

```json
{"type":"auth","credential":"<compact JWS>","conversation_id":"<uuid>"}
```

The frame is at most `4096` bytes, must be valid UTF-8, and is parsed by a strict token walker that accepts exactly the keys `type`, `credential`, and `conversation_id`, once each, with scalar values and no trailing token ([session.go:259-293](../../internal/edge/session.go#L259-L293), [session.go:310-346](../../internal/edge/session.go#L310-L346)). `type` must be `auth`; `conversation_id` must match the UUID grammar; an empty credential is rejected later as `4401`. The server replies `{"type":"ready"}` only after authorization and subscription, and every subsequent server frame is uniformly typed. There is no outbound send frame and no message body on the socket ([protocol.md:137-147](../contracts/protocol.md#L137-L147)).

**The `ready` frame is not a greeting.** It is a statement that the credential verified, the membership check passed, the Redis subscription was acknowledged, and the second membership check passed. A client that sends a hint-producing request after the TCP connect but before `ready` has not been admitted, and a server that writes `ready` before the checks has admitted on hope.

### 2.2 Origin is not authentication, but it is a boundary

`Origin` is a browser-enforced header, not a cryptographic proof. It can be absent in non-browser clients, and a native client can lie. It is still the right CSWSH defense because the attack depends on a browser attaching ambient credentials to an origin the server did not intend.

The edge accepts exactly one of these:

- no `Origin` at all, because the credential is a bearer token in the first frame and non-browser SDKs do not send one;
- exactly one value that canonicalizes to a configured `http://host[:port]` or `https://host[:port]` entry.

Multiple `Origin` headers, a comma-joined value, `"null"`, an empty value, a path, a query, a fragment, userinfo, a wildcard, or a port with a leading zero or above `65535` all fail closed ([config.go:100-154](../../internal/edge/config.go#L100-L154), [server.go:134-145](../../internal/edge/server.go#L134-L145)). `WS_ALLOWED_ORIGINS` defaults to empty, which means **every present `Origin` is rejected** while an absent `Origin` remains acceptable ([config.go:38-55](../../internal/edge/config.go#L38-L55), [protocol.md:131](../contracts/protocol.md#L131)). That default is deliberate: a browser deployment must opt in explicitly, while a server-side SDK works without inventing an origin.

`Cookie` is ignored rather than rejected. Browsers attach parent-domain cookies automatically, and no ambient cookie authorizes anything at the edge. Rejecting `Cookie` would break deployments that share a parent domain without adding security. The integration test opens an authenticated socket with a `Cookie` header and succeeds ([integration.py:3288-3292](../../tests/integration.py#L3288-L3292)).

Gorilla's `Upgrader.CheckOrigin` is set to `true` ([server.go:99-106](../../internal/edge/server.go#L99-L106)). That is not a bypass: the manual `originAllowed` check runs before `Upgrade`, and the upgrader is never reached without it. It is a deliberate split so the response is a small JSON `403` with `Cache-Control: no-store`, not Gorilla's default HTML error. The `TestCanonicalOriginPortStrictnessAndClaimDefenseInDepth` unit test pins the canonical port rules and proves a wrong-app claim is rejected before any subscribe ([edge_test.go:1446-1465](../../internal/edge/edge_test.go#L1446-L1465)).

### 2.3 Why Gorilla's read limit is zero

Gorilla's `SetReadLimit` is a convenient way to bound a frame, but a positive limit makes Gorilla send its own `1009` ("message too big") before application code sees the frame. F2.2 needs a single, stable application close code, `4408 ("invalid client frame")`, for an oversized, binary, non-UTF-8, duplicate-key, or malformed auth frame. It therefore sets `SetReadLimit(0)` and takes `NextReader` itself, reads through `io.LimitReader(reader, maxAuthBytes+1)`, and checks `utf8.Valid` ([session.go:136](../../internal/edge/session.go#L136), [session.go:271-289](../../internal/edge/session.go#L271-L289), [session.go:312-315](../../internal/edge/session.go#L312-L315)). A `4097`-byte frame is read as `4097`, rejected, and closed with `4408`; nothing above `4097` bytes is buffered and the remainder is not drained. The integration test sends `4097` bytes, binary bytes, duplicate keys, extra fields, a non-UUID, and trailing garbage, and expects `4408` every time ([integration.py:3313-3338](../../tests/integration.py#L3313-L3338)).

Compression is disabled (`EnableCompression: false`) so there is no `permessage-deflate` state and no zip-bomb amplification beyond the `4096`-byte auth bound ([server.go:99-102](../../internal/edge/server.go#L99-L102)). No subprotocol is negotiated; `Sec-WebSocket-Protocol` is rejected outright. Gorilla may still emit a standard `1002` for wire-level framing it rejects before application logic sees the frame; every application-initiated close uses the table below ([protocol.md:149-163](../contracts/protocol.md#L149-L163)).

### 2.4 The close-code vocabulary

The codes are part of the client contract, not diagnostic decoration. They tell a client whether to renew, resync, back off, or stop.

| Code | Trigger | Fixed reason | Client action |
| --- | --- | --- | --- |
| `1000` | Normal closure | `""` | None |
| `1012` | Service restart or drain | `service restart` | Reconnect with backoff |
| `4401` | Empty, malformed, invalid, wrong-app, or effectively expired credential | `authentication failed` | Renew the credential |
| `4403` | Missing `history` scope, non-member, missing room, or cross-app room | `not authorized` | Stop; do not retry blindly |
| `4408` | Admission timeout | `admission timeout` | Reconnect with a correct frame |
| `4408` | Malformed, oversized, binary, non-UTF-8, duplicate-key, or bad-UUID auth frame; post-`ready` data frame | `invalid client frame` | Stop; fix the client |
| `4409` | Queue overflow; a hint write timeout is counted as a slow-consumer close but ends at the transport layer | `slow consumer; resync history` | Resync history, then reconnect |
| `4429` | Connection or pending-admission cap | `connection limit reached` | Back off with jitter |
| `4503` | Broker, schema, or membership database unavailable | `unavailable` | Retry with backoff |

The constants live at [session.go:23-35](../../internal/edge/session.go#L23-L35) and the fixed status values at [session.go:42-53](../../internal/edge/session.go#L42-L53). No application close frame contains a token, subject, app, room, event identifier, channel, or raw database/broker error. The integration test asserts the exact `(code, reason)` pairs for malformed tokens, wrong-app tokens, expired tokens, missing scope, non-membership, unknown rooms, and a cross-app room ([integration.py:3354-3373](../../tests/integration.py#L3354-L3373)).

**Invariant E1.** A socket authenticates with exactly one bounded first text frame over TLS, never a URL, `Authorization` header, subprotocol, or cookie. The frame is at most `4096` bytes, valid UTF-8, strict JSON with the three exact keys, and received within `WS_ADMISSION_TIMEOUT` (`5s`). `Origin` is absent or exactly one configured canonical entry; `Cookie` is ignored. Every application close uses the fixed code and reason table, and no secret or identifier appears in a close frame or log line.

## 3. Act II — The hint stays a rumor

### 3.1 Seven fields and a wake-up

The socket does not carry messages. It carries a typed envelope around Hint v1:

```json
{"type":"hint","hint":{"schema_version":1,"event_id":"<uuid>","event_type":"message.created.v1","app":"<app>","conversation_id":"<uuid>","seq":1,"created_at":"2026-12-04T12:00:00.123456Z"}}
```

Hint v1 is exactly seven scalar fields ([hint.go:29-37](../../internal/broker/hint.go#L29-L37)). `EncodeHint` validates the channel, the event ID, the event type, a positive sequence, a non-zero timestamp, and a UTC year in `0000..9999`, lowercases the UUIDs, and formats the timestamp as `2006-01-02T15:04:05.000000Z` ([hint.go:46-60](../../internal/broker/hint.go#L46-L60)). `DecodeHint` is stricter than the encoder: it rejects duplicate keys, unknown keys, nested values, non-string/non-number scalars, non-canonical lowercase UUIDs, a schema version other than `1`, an event type other than `message.created.v1`, a non-positive `seq`, and a timestamp that does not round-trip the microsecond layout ([hint.go:62-116](../../internal/broker/hint.go#L62-L116)).

The envelope adds one transport discriminator and preserves the hint unchanged. That separation matters: the edge can add `ready`, `hint`, or a future frame type without changing the Hint v1 contract. The eight forbidden fields are as important as the seven present ones: no text, sender, message ID, `client_key`, `lease_token`, `attempt_count`, mention list, or message body. The integration test sends a message with a secret body and key, reads the raw WebSocket frame, and asserts that none of the body, key, message ID, principals, `client_key`, `lease_token`, or either JWS token appears ([integration.py:3153-3168](../../tests/integration.py#L3153-L3168)).

`event_id` is the **outbox row's** UUID, not the message's. `(conversation_id, seq)` identifies the canonical message; `event_id` deduplicates hints across republication and reconnects. `seq` is a JSON integer (`int64`); a TypeScript consumer must account for the `2^53 - 1` safe-integer ceiling.

### 3.2 Why bodies stay on HTTP

Putting bodies on the socket would create a second content path. That path would need its own membership check, its own history semantics, its own retention rules, and its own privacy review. It would also make the socket a delivery guarantee, which Redis Pub/Sub cannot provide. F2.2 chooses the opposite: the socket says "history may have advanced", and the client fetches the body through the ordinary authorized `GET /v1/conversations/{id}/messages?after=<cursor>` route ([protocol.md:123](../contracts/protocol.md#L123), [protocol.md:191-195](../contracts/protocol.md#L191-L195)).

This is why the edge is **read-only**. There is no send frame, no edit, no delete, no receipt, and no acknowledgement of durable consumption. The HTTP API remains independent of Redis. A broker outage can delay hints; it cannot stop a commit or a history read. F2.2 adds no PostgreSQL migration and no schema change beyond v4 ([F2.2.md:11-17](../engineering/evidence/F2.2.md#L11-L17)).

### 3.3 Direct and group rooms are the same membership decision

The HTTP `History` path authorizes direct and group members the same way. The edge matches it: a direct member and a group member are both authorized to subscribe; a non-member of either kind, a missing room, a cross-app room, and a credential without `history` all return the same `4403 ("not authorized")` ([protocol.md:167-171](../contracts/protocol.md#L167-L171)). A direct room is not a denial class. A credential minted for another `app` fails JWT verification and returns `4401`, matching HTTP `401`.

Roles do not gate delivery. A `manager` demoted to `member` keeps the socket because the socket grants no send, invite, or management authority beyond membership ([live-transport.md:41-47](../decisions/live-transport.md#L41-L47)). The integration test demotes `alice`, keeps her live group socket open, and delivers the next group hint (`seq=2`) to both `alice` and `bot` ([integration.py:3172-3187](../../tests/integration.py#L3172-L3187)); direct-room parity for both identities is exercised immediately above at [integration.py:3141-3151](../../tests/integration.py#L3141-L3151). The unit test covers the same rule: a role change returns `true` from `IsMember` and the hint is sent; a removal returns `false` and closes `4403`; a database failure returns `4503` without incrementing revocation ([edge_test.go:735-780](../../internal/edge/edge_test.go#L735-L780)).

**Invariant E2.** The socket carries exactly a typed envelope around Hint v1: seven metadata fields, no body, sender, message ID, client key, lease token, attempt count, or mention list. Bodies and canonical order remain PostgreSQL `messages(seq)` read through authorized HTTP history. The edge accepts no client data frames after `ready`. Direct and group members are authorized identically; roles do not gate delivery; a wrong app is `4401` and every other authorization failure is the uniform `4403`.

## 4. Act III — The six-step admission and the race window

### 4.1 Two failures that a single check cannot prevent

The admission problem is not "check the token." It is two independent races:

1. **The missed-hint race.** A hint published after the client's `ready` but before the Redis subscription is active is lost. The client can recover it from history, but the edge promised live delivery; a gap at the exact moment of admission is the worst possible time.
2. **The removed-mid-admission race.** A member starts admission, is removed, and the edge sends `ready` based on a membership snapshot taken before the removal. The first hint after `ready` is then delivered to a revoked principal.

A single check cannot close both. Checking membership once before subscribe leaves the second race. Subscribing after `ready` leaves the first. Subscribing before the check and sending `ready` without a second check leaves the second. The design uses both checks and places the subscription between them.

### 4.2 The six steps

`admit` is [session.go:171-238](../../internal/edge/session.go#L171-L238). The sequence is:

1. **Read and strictly validate the auth frame** ([session.go:180-183](../../internal/edge/session.go#L180-L183), [session.go:259-293](../../internal/edge/session.go#L259-L293)).
2. **Verify the credential** with `VerifyAt`, require `history`, and compute `effectiveExpiry = exp + identity.ClockLeeway` ([session.go:184-197](../../internal/edge/session.go#L184-L197)).
3. **Membership check #1** in PostgreSQL ([session.go:199-206](../../internal/edge/session.go#L199-L206)).
4. **`SUBSCRIBE` and ACK**, then start the hint reader immediately and buffer anything that arrives ([session.go:208-223](../../internal/edge/session.go#L208-L223)).
5. **Membership check #2**, plus expiry and drain checks ([session.go:225-232](../../internal/edge/session.go#L225-L232)).
6. **Write `{"type":"ready"}` and activate the session**, then forward buffered hints through the normal writer loop ([session.go:233-237](../../internal/edge/session.go#L233-L237)).

The order is the whole argument. Step 3 guarantees that an unauthorized socket opens **zero** Redis subscriptions: the `Subscribe` call at [session.go:213](../../internal/edge/session.go#L213) is after the `IsMember` call at [session.go:200](../../internal/edge/session.go#L200), and the unit test asserts `wantSubscribe = 0` for a non-member and for every pre-subscribe failure ([edge_test.go:482-540](../../internal/edge/edge_test.go#L482-L540)). Step 4 guarantees that no hint published after `ready` is missed: the subscription is acknowledged before `ready`, and the reader goroutine starts before the second check, so hints that arrive during the check are queued, not dropped. Step 5 catches a leave or removal committed before its `READ COMMITTED` snapshot. Step 6 is the only point at which the client is told it is live.

The `ready` write itself uses the same `writeText` gate as a hint, with `hint=false` so a timeout during admission is an admission failure rather than a slow-consumer close ([session.go:233](../../internal/edge/session.go#L233), [session.go:651-677](../../internal/edge/session.go#L651-L677)). `activate` runs only after the write returns success; it transitions the session from pending to active, increments `admissions` and `connectionsActive`, and releases the pending slot ([server.go:212-221](../../internal/edge/server.go#L212-L221)).

### 4.3 What the first check buys

The first check is not redundant with the second. It is the difference between an unauthorized probe and a Redis subscription. Without it, an attacker could open a socket, send a malformed or unauthorized credential, and force the edge to dial Redis on every attempt. With it, a denial by scope, token, app, or membership never reaches the broker. The integration test sends missing-scope, non-member, public-open non-member, direct non-member, unknown-room, and cross-app-room attempts and receives the same `4403`; the unit test additionally asserts that the broker's `Subscribe` count is zero for the pre-subscribe denials ([integration.py:3362-3373](../../tests/integration.py#L3362-L3373), [edge_test.go:482-540](../../internal/edge/edge_test.go#L482-L540)).

The uniform `4403` is an anti-oracle property. A non-member of a private group, a non-member of a public open group, a non-member of a direct room, and a caller naming a random UUID all look the same. The edge does not reveal whether the room exists, what kind it is, or whether the caller was ever a member.

### 4.4 What the second check buys, and what it does not

The second check runs after the subscription and before `ready`. It catches a removal that committed before its `READ COMMITTED` snapshot. It cannot catch a removal that commits after that snapshot and before `ready` reaches the peer. That residual window is real and is stated in the decision ([live-transport.md:43-47](../decisions/live-transport.md#L43-L47)). The next outbound hint check or idle sweep closes `4403` without delivering a post-revocation hint after the check. The contract is therefore a bound, not a magical linearization:

> A removal can still commit after the second check and before `ready` reaches the peer; in that case the very next outbound hint check or idle sweep closes `4403`. A frame already past that check may still be written; the next check closes it.

The same check-then-write boundary applies to every post-`ready` hint. The pre-write `IsMember` query and `WriteMessage` are separate operations. A removal that commits after the query's snapshot but before the write can still allow that one already-authorized frame. The invariant is a bounded check, not an atomic lease on membership; closing the gap needs a membership incarnation or change feed.

The unit test `TestHintsBufferedBeforeReady` makes the race concrete: it blocks the second membership check, pushes a hint into the fake subscription, and proves the hint is in the queue but neither admitted nor dispatched. When the check returns, the client receives `ready` and then the buffered hint; the third membership check (the per-dispatch one) is the one that authorizes the write ([edge_test.go:570-606](../../internal/edge/edge_test.go#L570-L606)).

### 4.5 Pre-ready buffering is bounded too

The buffer that closes the missed-hint race is the same `outboundQueue` that protects the steady state. It is not an unbounded admission buffer. `push` checks `q.length + q.inFlightHints >= maxHints` and `q.bytes + q.inFlightBytes + len(frame) > maxBytes` ([session.go:354-365](../../internal/edge/session.go#L354-L365)). If a client is already too slow to drain pre-ready hints, the session overflows and closes with the slow-consumer path instead of growing without bound. The `256`/`64 KiB` defaults apply before `ready` exactly as they do after it.

**Invariant E3.** Admission is exactly six ordered steps: strict auth frame, credential and `history` verification, `IsMember` #1, `SUBSCRIBE` ACK plus immediate buffering, `IsMember` #2 plus expiry and drain checks, then `ready` and `activate`. A socket denied at or before check #1 opens zero Redis subscriptions; one revoked between the ACK and check #2 may hold one briefly and closes before `ready`. A hint published after the ACK is buffered until `ready`. A removal committed before the second check's snapshot is denied before `ready`; a removal after that snapshot is closed by the next dispatch or idle sweep. Every pre-`ready` failure counts as an admission failure, not a revocation close.

## 5. Act IV — Who is still allowed after `ready`?

### 5.1 Membership is a fact with a timestamp

A membership row can change at any time. The edge cannot subscribe to PostgreSQL changes in F2.2: a Redis control publish would put membership events into the write path, and a `LISTEN/NOTIFY` bridge is deliberately deferred to F4/F5 ([live-transport.md:47](../decisions/live-transport.md#L47)). The edge therefore polls the fact, but it polls it at two different cadences:

- **Before every outbound hint write**, because a hint that waited behind a slow write must not bypass a revocation that committed while it waited.
- **On an idle sweep every 15 seconds**, because a revoked socket with no traffic still must close.

The query is one lock-free statement:

```sql
SELECT EXISTS (SELECT 1 FROM members WHERE app = $1 AND conversation = $2 AND principal = $3)
```

at [membership.go:5-17](../../internal/storage/membership.go#L5-L17). It is deliberately not cached. A cache would need invalidation, and an invalidation channel is the control-plane complexity F2.2 is avoiding. The cost is an F3 measurement, not an assumption ([live-transport.md:47](../decisions/live-transport.md#L47)).

### 5.2 Per-dispatch revalidation before the write

The writer loop does not pop a hint and write it immediately. When a dispatch is available, it starts a membership check, waits for the result, and only then writes the frame ([session.go:570-598](../../internal/edge/session.go#L570-L598)). The check is the same `isMember` helper with `RevalidationTimeout` ([session.go:240-252](../../internal/edge/session.go#L240-L252)). A false result increments `messaging_ws_revocation_closes_total` and returns `4403`; a database error or timeout fails closed with `4503` and drops the hint; a true result writes the frame and increments `messaging_ws_hints_sent_total`.

The `writeText` gate is a second line of defense ([session.go:651-677](../../internal/edge/session.go#L651-L677)). It rechecks the terminal state and `effectiveExpiry` immediately before `WriteMessage`. That is what prevents a hint that was authorized at dispatch time from being written after a concurrent expiry or drain signal. The membership check is the authorization; the write gate is the deadline.

The integration test proves the difference between a timer and a per-dispatch check. It sets `WS_REVALIDATION_INTERVAL=60s`, removes one member and makes another leave, waits 250 ms, and confirms all three sockets are still active with zero revocation closes. Then it sends one message as the keeper. The removed and departed sockets close `4403` immediately, without waiting for the 60-second sweep; the keeper receives the hint ([integration.py:3404-3442](../../tests/integration.py#L3404-L3442)). That is the per-dispatch path.

### 5.3 The idle sweep anchor

The idle sweep is scheduled at `lastCheckStartedAt + WS_REVALIDATION_INTERVAL`, not at the return of the last write. `lastCheck` is seeded from the second admission check's start time ([session.go:225-237](../../internal/edge/session.go#L225-L237), [session.go:532](../../internal/edge/session.go#L532)). When a check starts, the code records `lastCheck = s.now()` before launching it ([session.go:611-615](../../internal/edge/session.go#L611-L615)). The sweep deadline is `lastCheck.Add(interval)` ([session.go:602](../../internal/edge/session.go#L602)).

Why the anchor matters: suppose a write blocks for 9.9 seconds. If the next sweep were scheduled from the write's return, the revocation window would stretch to 24.9 seconds. Anchoring to the check start means the sweep is due 15 seconds after the check began, and the 9.9-second write consumes the budget rather than extending it. The unit test `TestIdleSweepAnchoredToAdmissionCheckStart` advances a fake clock by `RevalidationInterval + 1ms` during the second admission check and proves the idle socket closes `4403` with one revalidation and one revocation close ([edge_test.go:782-806](../../internal/edge/edge_test.go#L782-L806)). The integration test uses a 400 ms interval, removes an idle member, sends no message, and observes `4403` plus the revocation counter ([integration.py:3444-3462](../../tests/integration.py#L3444-L3462)).

The total revocation-to-close latency is bounded by `min(next dispatch, 15s)` plus any already-authorized in-flight write (up to `WS_WRITE_TIMEOUT`) and the `WS_REVALIDATION_TIMEOUT` database check. A peer-visible close cannot be guaranteed on blocked TCP; the process closes its side within the bound. This is the honest statement of the guarantee ([live-transport.md:47](../decisions/live-transport.md#L47)).

### 5.4 Expiry is not revocation

All expiry predicates use `effectiveExpiry = exp + identity.ClockLeeway` (`5s`), matching HTTP's acceptance window ([identity.go:17-21](../../internal/identity/identity.go#L17-L21), [session.go:191-194](../../internal/edge/session.go#L191-L194)). The same value is used at admission, before `ready`, before every write, in the write-deadline clamp, and in the independent expiry timer ([session.go:550-552](../../internal/edge/session.go#L550-L552), [session.go:618-626](../../internal/edge/session.go#L618-L626), [session.go:657-665](../../internal/edge/session.go#L657-L665)). A token inside the five-second grace can connect for the remainder of that grace; at equality it is expired.

The distinction between `4401` and `4403` is not cosmetic:

- `4401 ("authentication failed")` means renew the credential. The token is empty, malformed, invalid, wrong-app, or effectively expired. It does **not** increment `messaging_ws_revocation_closes_total`.
- `4403 ("not authorized")` means stop and do not retry blindly. The token is valid but lacks `history`, or the principal is not a member, or the room is missing or cross-app. A membership denial increments the revocation counter.
- `4503 ("unavailable")` means the database or broker could not answer. It fails closed and does not pretend the member is present.

The integration test opens a socket with a two-second TTL, waits for `4401` after the effective expiry, and asserts that `messaging_ws_revocation_closes_total` stays `0` ([integration.py:3503-3535](../../tests/integration.py#L3503-L3535)). The unit test `TestLiveCredentialExpiry` pins the close to within 500 ms of `exp + ClockLeeway` and asserts no revocation count ([edge_test.go:640-661](../../internal/edge/edge_test.go#L640-L661)).

### 5.5 Role changes, rejoin, and the missing incarnation

A role change from `manager` to `member` is not a revocation because the socket grants no role authority. An open-group leave followed by a rejoin is a new membership, not a ban. The edge sees only current membership; it does not track membership history.

That creates a residual window: if a leave and a rejoin both commit between two checks, the edge sees the member present at both checks and never observes the gap. Schema v4 has no membership incarnation or version, so the edge cannot distinguish "the same membership" from "a new membership with the same key." Closing that window needs an incarnation or a change feed and is deferred ([protocol.md:173](../contracts/protocol.md#L173), [live-transport.md:47](../decisions/live-transport.md#L47)). The integration test deliberately exercises the observable part: a rejoiner leaves (the socket closes `4403`), misses `seq=1`, rejoins, and a fresh `RoomSyncer` catches up `seq=1` and then receives live `seq=2` ([integration.py:3464-3486](../../tests/integration.py#L3464-L3486)). The unobservable leave-and-rejoin-between-checks case is not claimed.

### 5.6 Why not a control channel?

A Redis control publish on membership change would put membership events into the write path, which must remain Redis-free. It would also make the edge depend on a second Redis channel and a second delivery guarantee. A PostgreSQL `LISTEN/NOTIFY` bridge is a better fit but adds a long-lived listener, reconnect logic, and a duplicate-suppression problem; F4/F5 own that decision if the 15-second bound proves too slow. F2.2 chooses the simpler bounded poll and pays for it with per-dispatch queries. That is a scope choice, not a claim that polling is free.

**Invariant E4.** After `ready`, membership is rechecked with one lock-free `READ COMMITTED` statement immediately before every outbound hint write and on an idle sweep every `WS_REVALIDATION_INTERVAL` anchored to `lastCheckStartedAt`. The check and the write are not atomic: a removal that commits after the check's snapshot but before `WriteMessage` can still allow that one frame, and the next check or sweep closes `4403`. A false result closes `4403` and increments the revocation counter exactly once per socket; a database error or timeout fails closed with `4503`; the close frame is best-effort on a blocked socket. Expiry uses `effectiveExpiry = exp + 5s`, closes `4401` where writable, and never counts as a revocation. Role changes keep the socket. A leave-and-rejoin pair that both commit between two checks is unobservable under schema v4 and is not claimed.

## 6. Act V — One writer, one queue, one bound

### 6.1 The concurrency shape

A session has four kinds of work:

- the **serve goroutine**, which reads the auth frame, runs admission, and owns the writer loop;
- the **client reader goroutine**, which calls `NextReader` after `ready` and converts any data frame into `4408`;
- the **Redis reader goroutine**, which calls `Receive`, decodes hints, deduplicates them, and enqueues frames;
- **membership-check goroutines**, which run one bounded `IsMember` query and send the result on a one-element channel.

Only the serve goroutine writes application frames to an admitted WebSocket; the over-capacity path writes one close frame before any session loop starts, and the HTTP server writes the 101 handshake before `serve`. The reader goroutines mutate session state under `session.mu` and call `notify`, but they never call `WriteMessage`. That is the single-writer rule. It removes the need for a write mutex around application frames and makes the queue the only place where producers can accumulate work ([session.go:397-461](../../internal/edge/session.go#L397-L461), [session.go:516-632](../../internal/edge/session.go#L516-L632)).

The two mutexes are structurally disjoint:

- `Server.mu` protects the session map, the pending/active counts, and the capacity counters ([server.go:58-63](../../internal/edge/server.go#L58-L63)).
- `session.mu` protects the raw connection, the terminal status, the queue, and the heartbeat state ([session.go:67-76](../../internal/edge/session.go#L67-L76)).

The code never holds the server mutex while it takes a session mutex. `Drain` copies the session slice under `s.mu`, releases it, and only then calls `x.stop`, which takes `x.mu` ([server.go:243-266](../../internal/edge/server.go#L243-L266), [session.go:110-123](../../internal/edge/session.go#L110-L123)). The practical order is `Server.mu` before `session.mu`; the implementation enforces it by not nesting them. That is what keeps `stop` from deadlocking against `activate` or `release`.

### 6.2 In-flight-inclusive bounds

The queue is a ring of frame slices with a head, a length, and a byte count ([session.go:348-389](../../internal/edge/session.go#L348-L389)). `push` refuses a frame when:

```go
q.length+q.inFlightHints >= maxHints || q.bytes+q.inFlightBytes+len(frame) > maxBytes
```

at [session.go:354-356](../../internal/edge/session.go#L354-L356). `pop` increments `inFlightHints` and `inFlightBytes`; `completeInFlight` decrements them after the write returns ([session.go:367-389](../../internal/edge/session.go#L367-L389)). The in-flight frame is therefore counted against the bound while it is being written, not only while it is queued. Without that, a `256`-hint queue plus one frame in flight would be a `257`-hint buffer, and a byte bound could be exceeded by the largest frame.

The defaults are `WS_MAX_QUEUE_HINTS=256` and `WS_MAX_QUEUE_BYTES=65536` ([config.go:38-55](../../internal/edge/config.go#L38-L55)). The configuration accepts `1..4096` hints and `512..4194304` bytes ([config.go:61-73](../../internal/edge/config.go#L61-L73)). The unit test `TestInFlightHintCountsAgainstQueueBounds` sets `MaxQueueHints=1` and proves that one in-flight hint plus one queued hint overflows; a second case uses a `512`-byte budget and proves the in-flight bytes count too ([edge_test.go:1379-1423](../../internal/edge/edge_test.go#L1379-L1423)).

### 6.3 The write deadline and the slow-consumer path

Every ready and hint write goes through `writeText` ([session.go:651-677](../../internal/edge/session.go#L651-L677)). The deadline is:

```text
min(now + WS_WRITE_TIMEOUT, effectiveExpiry, drainDeadline)
```

The `clamped` flag records whether expiry or drain shortened the write budget. If the write fails with a timeout, the frame is a hint, the deadline was not clamped, the process is not draining, and the token has not expired, the session records a slow-consumer close ([session.go:666-674](../../internal/edge/session.go#L666-L674)). Otherwise the timeout is attributed to expiry or drain, not to the client. `TestExpiryClampedWriteDoesNotCountSlowConsumer` pins that distinction: a write blocked past the token's effective expiry closes the transport but leaves `slow_consumer_closes_total` at zero ([edge_test.go:1425-1444](../../internal/edge/edge_test.go#L1425-L1444)).

There are two slow-consumer outcomes:

- **Queue overflow.** The Redis reader clears the queue, sets the terminal status to `slowConsumer`, records the close once, cancels the session, closes the subscription, and notifies the writer. The writer returns the terminal status, and `serve` writes `4409 ("slow consumer; resync history")` where the socket is still writable ([session.go:438-453](../../internal/edge/session.go#L438-L453), [session.go:683-688](../../internal/edge/session.go#L683-L688)).
- **Hint write timeout.** The socket is already too slow to accept a frame within `WS_WRITE_TIMEOUT`; the code returns `transportEnded` and counts the slow close, because a peer that cannot drain a hint cannot be relied on to receive a close frame either. The integration test accepts `4409` or a transport drop for exactly this reason ([integration.py:3731-3732](../../tests/integration.py#L3731-L3732)).

There is no silent drop of the oldest hint. A drop would leave the client unable to distinguish a quiet room from loss. The client must resync history after either outcome.

### 6.4 The dedup ring

The Redis reader decodes each payload with `DecodeHint`, checks the app and conversation against the session, and suppresses duplicate `event_id` values through a bounded `256`-entry FIFO ring ([session.go:397-460](../../internal/edge/session.go#L397-L460)). The ring is a fixed array plus a map, not an unbounded set. When the ring is full, the oldest event ID is evicted; a duplicate older than `256` hints can be delivered again. That is acceptable because `event_id` deduplication is a short-window optimization, not a delivery guarantee. The client deduplicates across reconnects, cache eviction, and devices.

The unit test `TestDeduplicationWindow` sends `256` distinct hints, then a duplicate of `1` (suppressed), then `257` (delivered), then `1` again (now evicted and delivered). It asserts exactly `258` hint writes ([edge_test.go:808-824](../../internal/edge/edge_test.go#L808-L824)). The integration test publishes the same hint twice and a second hint once, and receives exactly `[1, 2]` with `messaging_ws_hints_sent_total == 2` ([integration.py:3573-3593](../../tests/integration.py#L3573-L3593)).

### 6.5 The WebSocket heartbeat

The edge sends a WebSocket ping every `WS_PING_INTERVAL` (`30s`) and requires a matching pong within `WS_PONG_TIMEOUT` (`10s`). The ping payload is a random nonce; `receivePong` matches the nonce and the deadline ([session.go:553-563](../../internal/edge/session.go#L553-L563), [session.go:474-486](../../internal/edge/session.go#L474-L486)). A client ping is answered with a pong through the same writer loop ([session.go:463-472](../../internal/edge/session.go#L463-L472), [session.go:564-568](../../internal/edge/session.go#L564-L568)). A missing pong closes the transport without inventing an application close code; the client sees a transport drop and reconnects with backoff.

**Invariant E5.** One serve goroutine writes every application frame of an admitted session; reader and checker goroutines only mutate state and notify. The queue holds at most `WS_MAX_QUEUE_HINTS` (`256`) frames or `WS_MAX_QUEUE_BYTES` (`65536`) serialized bytes, including the frame currently in flight. Every ready and hint write has a `WS_WRITE_TIMEOUT` (`10s`) deadline clamped by `effectiveExpiry` and the drain deadline. Overflow discards the queue and closes `4409`; a hint write timeout closes the transport and counts the slow close; neither path silently drops the oldest hint. Duplicate `event_id` values are suppressed by a `256`-entry per-socket FIFO ring, and a `30s` ping with a `10s` pong deadline detects a dead peer.

## 7. Act VI — A dedicated connection and a canary

### 7.1 Why the subscriber cannot share the publisher pool

The F2.1 publisher is a pooled request/response client: acquire a socket, send `PUBLISH`, read an integer, release. A Pub/Sub connection is a different state machine. After `SUBSCRIBE`, the socket carries asynchronously pushed arrays, and the client can write only a small set of commands. It cannot be returned to a pool between requests.

`SubscribeWithKeepalive` therefore calls `c.acquire(ctx, true)` with `fresh=true` ([pubsub.go:182-220](../../internal/broker/pubsub.go#L182-L220), [redis.go:180-218](../../internal/broker/redis.go#L180-L218)). `fresh` bypasses the idle list and dials a new socket. The subscription owns that socket until `Close`, which closes it rather than releasing it to the pool ([pubsub.go:42-55](../../internal/broker/pubsub.go#L42-L55)). The publisher and subscriber never share a connection.

The connection uses the same F2.1 configuration path as the publisher: `redis` or `rediss`, a mandatory password, an optional ACL username, only the database paths `""`, `"/"`, or `"/0"`, and TLS 1.2 or newer for `rediss` ([redis.go:78-170](../../internal/broker/redis.go#L78-L170)). The edge's Compose URL is `redis://edge:...@redis:6379/0` in the lab; a deployed edge would use `rediss` at the trusted boundary.

The handshake is deliberately small:

1. `AUTH` with the optional ACL username and the mandatory password. The reply must be exactly `+OK`, and the socket buffer must be empty before the next command ([pubsub.go:193-203](../../internal/broker/pubsub.go#L193-L203)).
2. `SUBSCRIBE <channel>`. The reply must be exactly `["subscribe", channel, 1]` ([pubsub.go:204-213](../../internal/broker/pubsub.go#L204-L213)).
3. Clear the handshake deadline; the caller owns the subscription ([pubsub.go:214](../../internal/broker/pubsub.go#L214)).

The channel is re-parsed and canonicalized before the command, so a caller cannot smuggle a non-canonical channel into the subscription ([pubsub.go:163-169](../../internal/broker/pubsub.go#L163-L169)).

### 7.2 The frame grammar is exact

`readPubsubFrame` does not use a generic RESP parser. It peeks one byte; a `-` is an error reply; anything other than `*` is `ErrBroker`; the array header must be exactly `*<0..4>\r\n`; each element is read by the bounded `readReply` ([pubsub.go:104-136](../../internal/broker/pubsub.go#L104-L136)). The `pubsubFrame` predicates then require exact shapes:

- `ack(tag, channel, count)` requires a three-element array whose tag is a bulk or simple string, whose second element is the exact channel bulk string, and whose third element is the exact integer count ([pubsub.go:142-144](../../internal/broker/pubsub.go#L142-L144)).
- `message(channel)` requires a three-element array with the exact `message` tag, the exact channel, and a bulk payload ([pubsub.go:146-148](../../internal/broker/pubsub.go#L146-L148)).
- A pong must be exactly `["pong", nonce]` ([pubsub.go:271](../../internal/broker/pubsub.go#L271)).

A mismatched channel, a nested reply, or a malformed Hint v1 counts as a subscription error, closes the subscription, and closes the socket `4503` ([session.go:411-423](../../internal/edge/session.go#L411-L423)). The frame bounds are the same `maxLine = 4096` and `maxBulk = 65536` used by the publisher ([redis.go:244-245](../../internal/broker/redis.go#L244-L245), [redis.go:267-315](../../internal/broker/redis.go#L267-L315)).

### 7.3 Subscribed-mode `PING` is not `+PONG`

A TCP connection can stay open while the Redis application path is dead: the kernel acknowledges bytes, but no Pub/Sub message ever arrives. A publisher's `PING` would not catch this because the subscriber is in a different connection state. In RESP2 subscribed mode, `PING <nonce>` is answered by `["pong", <nonce>]`, not `+PONG` ([pubsub.go:222-229](../../internal/broker/pubsub.go#L222-L229), [live-transport.md:61](../decisions/live-transport.md#L61)).

The keepalive is independent of hint traffic. `nextFrame` starts a timer only when no nonce is outstanding; the timer writes `PING` while the owner reads; `Receive` checks the outstanding pong even when messages are arriving continuously ([pubsub.go:231-284](../../internal/broker/pubsub.go#L231-L284)). A matching pong clears the nonce and the socket deadline. A non-matching pong is `ErrBroker`. A missing pong hits the socket deadline, `withContext` closes the socket, and `receiveHints` stops `4503` so the client reconnects and catches up through history.

The defaults are `WS_BROKER_PING_INTERVAL=15s` and `WS_BROKER_PONG_TIMEOUT=5s`, parsed in `main.go` rather than in `edge.Config` ([main.go:305-320](../../cmd/messaging/main.go#L305-L320)). They are passed to the subscriber through `edgeSubscriber` ([main.go:507-521](../../cmd/messaging/main.go#L507-L521)). The unit tests cover subscribed keepalive, blocked-write deadlines, interrupted reads, and exact pong matching ([pubsub_test.go:212-271](../../internal/broker/pubsub_test.go#L212-L271), [pubsub_test.go:273-350](../../internal/broker/pubsub_test.go#L273-L350), [pubsub_test.go:398-435](../../internal/broker/pubsub_test.go#L398-L435)).

### 7.4 The nil-UUID canary

`/readyz` must answer a stronger question than "the process is alive." It must answer "this edge can authenticate to Redis, subscribe to an app-scoped channel, and unsubscribe." `CheckSubscribe` uses the channel:

```text
messaging:v1:app:<app>:conv:00000000-0000-0000-0000-000000000000
```

([pubsub.go:286-320](../../internal/broker/pubsub.go#L286-L320)). The nil UUID matches the ACL pattern and never collides with a generated room. The check subscribes with keepalive disabled, sends `UNSUBSCRIBE`, and requires `["unsubscribe", channel, 0]`, skipping at most eight messages that were published during the check. A `NOPERM` on `SUBSCRIBE` or `UNSUBSCRIBE` fails readiness.

The edge's `ready` path is singleflight-coalesced with a one-second bound ([server.go:311-352](../../internal/edge/server.go#L311-L352)). It checks `draining`, the caller's context, the schema compatibility closure, and the canary subscribe, in that order. Overlapping scrapes share one check. A timed-out check returns `false` even if the goroutine has not yet published a result, so a scrape cannot hang. The integration test starts a disposable edge with the `worker` Redis credentials (which lack `SUBSCRIBE`), waits for `/healthz` to be `200`, and asserts `/readyz` is `503 {"error":"unready"}` because the canary gets `NOPERM` ([integration.py:3773-3780](../../tests/integration.py#L3773-L3780)).

`/healthz` is process liveness only. `/readyz` is schema v4 plus the canary plus not draining. The HTTP API's `/readyz` remains independent of Redis. During a Redis stop, the API stays `200`, the edge flips to `503`, and a message can still be committed and read from PostgreSQL ([integration.py:3787-3814](../../tests/integration.py#L3787-L3814)).

### 7.5 The least-privilege ACL

The Compose Redis service is a non-root, read-only, capability-dropped container with `no-new-privileges`, a `16 MiB` `tmpfs`, and no host port ([compose.yaml:28-60](../../compose.yaml#L28-L60)). `default off` makes unauthenticated commands fail. The ACL lines are:

```text
user worker on >$REDIS_PASSWORD &messaging:v1:app:demo:conv:* -@all +ping +publish
user testsub on >$REDIS_TEST_PASSWORD &messaging:v1:app:*:conv:* -@all +ping +publish +subscribe +unsubscribe
user edge on >$REDIS_EDGE_PASSWORD resetchannels &messaging:v1:app:demo:conv:* -@all +ping +subscribe +unsubscribe
user testedge on >$REDIS_TEST_PASSWORD resetchannels &messaging:v1:app:*:conv:* -@all +ping +subscribe +unsubscribe
```

at [compose.yaml:50-54](../../compose.yaml#L50-L54). The file writes `$$` so Compose leaves a literal `$` for the container shell; the block above shows the resulting Redis configuration. The `edge` user can `PING`, `SUBSCRIBE`, and `UNSUBSCRIBE` only to the local `demo` app's conversation pattern. It cannot `PUBLISH`, and it has no authority outside that pattern. The `testedge` user is the verifier/drill identity; it is broader on purpose and is not the edge's production identity. The `worker` user has `+publish` but no `+subscribe`; the edge has `+subscribe` but no `+publish`. The separation is what prevents a compromised edge from forging hints and a compromised worker from consuming them.

The integration test authenticates as `edge`, succeeds on `PING`, fails with `NOPERM` on `PUBLISH`, succeeds on `SUBSCRIBE` to the demo channel, and fails with `NOPERM` on another app's channel ([integration.py:3751-3762](../../tests/integration.py#L3751-L3762)). The live-delivery test inspects the edge container and asserts `ReadonlyRootfs`, `CapDrop: ALL`, and `no-new-privileges` ([integration.py:3112-3117](../../tests/integration.py#L3112-L3117)).

**Invariant E6.** Each authorized socket uses one dedicated, non-pooled RESP2 Pub/Sub connection with a mandatory password, exact `["subscribe", channel, 1]` and `["message", channel, payload]` frames, bounded line and bulk reads, and sanitized failures. A `PING <nonce>` in subscribed mode must receive `["pong", nonce]`; a missing pong closes `4503`. `/readyz` is singleflight-coalesced with a `1s` bound and proves schema v4 plus a `SUBSCRIBE`/`UNSUBSCRIBE` canary on the nil-UUID channel. The `edge` ACL is read-only, app-scoped, and has no `+publish`. The API remains Redis-free.

## 8. Act VII — The deploy that ends on purpose

### 8.1 The drain sequence

`Drain` is [server.go:241-309](../../internal/edge/server.go#L241-L309). The first caller:

1. takes `s.mu`, sets `drainDeadline = now + WS_DRAIN_TIMEOUT`, stores `draining = true`, cancels the shared readiness context, and copies the session slice;
2. releases `s.mu` and calls `x.stop(serviceRestart)` on every session;
3. waits for `sessionWG` or the drain deadline or the caller's context;
4. on a timeout, force-closes every session's raw TCP connection and waits up to one additional second for the goroutines to join;
5. records `messaging_ws_drain_seconds`, logs `edge_drain` with `outcome` and `duration_ms`, publishes `drainErr`, and closes `drainDone`.

`x.stop(serviceRestart)` sets the terminal status, cancels the session context, wakes a pending first-frame read with a read deadline, and notifies the writer ([session.go:110-123](../../internal/edge/session.go#L110-L123)). The writer loop sees the terminal status and returns `serviceRestart`; `serve` writes `1012 ("service restart")` where the socket is writable ([session.go:536-539](../../internal/edge/session.go#L536-L539), [session.go:683-688](../../internal/edge/session.go#L683-L688)). A pending admission is denied with `serviceRestart` because `deny` overrides the read timeout with the terminal status ([session.go:171-178](../../internal/edge/session.go#L171-L178)). New upgrades are refused with `503 {"error":"service_unavailable"}` because `WSHandler` checks `draining` before the upgrade and `reserve` returns nil ([server.go:124-130](../../internal/edge/server.go#L124-L130), [server.go:189-210](../../internal/edge/server.go#L189-L210)).

`runEdge` stops the WebSocket listener concurrently with `Drain` so `/readyz` flips to `503` immediately even if a non-upgraded HTTP request stalls ([main.go:601-617](../../cmd/messaging/main.go#L601-L617)). It shuts the operations listener down last so `/healthz`, `/readyz`, and `/metrics` stay observable through the drain ([main.go:619-626](../../cmd/messaging/main.go#L619-L626)). Compose grants `15s`, covering the `10s` drain and the `2s` operations-shutdown margin ([compose.yaml:98-101](../../compose.yaml#L98-L101)).

### 8.2 Bounded even when a dependency stalls

The drain is bounded in three independent ways:

- **The drain deadline.** `Drain` waits at most `WS_DRAIN_TIMEOUT` for sessions.
- **The forced close.** After the deadline, it calls `x.forceClose`, which sets `forced` and closes the raw connection even if a handler is blocked in a write ([session.go:93-101](../../internal/edge/session.go#L93-L101)).
- **The post-force join grace.** It waits at most one more second for `sessionWG`, so an uninterruptible driver call cannot hold process shutdown past the grace period ([server.go:287-302](../../internal/edge/server.go#L287-L302)).

The unit tests pin each: `TestDrain` closes an active and a pending socket `1012`, flips `/readyz`, records a positive drain duration, and refuses a new upgrade with `503` ([edge_test.go:1149-1170](../../internal/edge/edge_test.go#L1149-L1170)); `TestDrainForceClosesInFlightWrite` blocks a write and proves `Drain` returns `DeadlineExceeded` with the session joined ([edge_test.go:1172-1190](../../internal/edge/edge_test.go#L1172-L1190)); `TestDrainBoundedWhenStoreIgnoresCancel` makes the store ignore cancellation and proves `Drain` still returns within 2.5 seconds ([edge_test.go:1192-1220](../../internal/edge/edge_test.go#L1192-L1220)).

The integration test opens a subscription, stops the edge container with `docker stop -t 15`, receives `1012 ("service restart")`, confirms exit status `0`, and finds `edge_drain` in the logs ([integration.py:3840-3861](../../tests/integration.py#L3840-L3861)). It then greps the logs for the app, room, message IDs, outbox IDs, message bodies, both JWS tokens, and all four Redis/database passwords, and finds none ([integration.py:3862-3874](../../tests/integration.py#L3862-L3874)).

### 8.3 The process boundary is the rollback

F2.2 adds no migration and no schema change beyond v4. Reverting the edge is a process-level redeploy: stop the `edge` service, redeploy the previous binary, and leave PostgreSQL, Redis, the API, and the worker untouched ([live-transport.md:110](../decisions/live-transport.md#L110)). There is no schema rollback to reason about. The API and worker remain independently deployable; the edge is a separate `messaging edge` subcommand with its own `12/4` database pool defaults ([main.go:39-42](../../cmd/messaging/main.go#L39-L42), [main.go:643-679](../../cmd/messaging/main.go#L643-L679)).

**Invariant E7.** Shutdown atomically flips `/readyz` to unready, seals admission, stops the WebSocket listener, signals pending and ready sessions, finishes or closes bounded in-flight writes, sends `1012 ("service restart")` where writable, stops dispatching queued hints, force-closes stragglers at the `WS_DRAIN_TIMEOUT` cutoff, records `messaging_ws_drain_seconds`, logs one `edge_drain` record, and shuts the operations listener down last. The process exits within Compose's `15s` grace even when a database call or socket write stalls. No secret, room, event, body, token, or channel appears in the drain log.

## 9. Act VIII — The client owns the gap

### 9.1 The cursor is client-owned

The edge never stores a per-client cursor. It cannot: a socket is ephemeral, and F2.2 has no durable consumer state. The client persists the highest contiguous `seq` it has rendered per conversation and reconnects with a fresh credential. Canonical history is fetched over HTTP with `GET /v1/conversations/{id}/messages?after=<cursor>`: `after` is exclusive, results ascend by `seq`, and `limit` is `1..100` (default `50`) ([protocol.md:191-195](../contracts/protocol.md#L191-L195)).

The catch-up rule is:

1. subscribe and wait for `ready`;
2. buffer every hint;
3. page history from the cursor while `len(page) == limit` **or** `maxBufferedHintSeq > cursor`;
4. apply only messages whose `seq == cursor + 1`, advancing the cursor contiguously;
5. stop when `len(page) < limit` and no buffered hint is above the cursor.

The off-by-one trigger is **`hint.seq > cursor`**, never `hint.seq > cursor + 1`. If `GET /messages?after=10` returns `[]` and `seq = 11` lands while the page is in flight, `11 > 10` must trigger another fetch. The rule `11 > 11` would strand `seq = 11` until an unrelated later hint ([live-transport.md:55](../decisions/live-transport.md#L55), [protocol.md:193](../contracts/protocol.md#L193)).

### 9.2 The catch-up loop in the SDK

`RoomSyncer.catch_up` implements the rule at [messaging.py:920-960](../../sdk/python/messaging.py#L920-L960). It records the cursor before a page, fetches one page, applies every message in order, then:

- if the page is empty and no hint is ahead, it is done;
- if the page is empty but a hint is ahead, it retries up to `max_empty_retries` and then raises `SyncGapError` rather than spinning forever;
- if the page is non-empty and `len(page) < limit` and no hint is ahead, it is done;
- if the cursor advanced, it resets the retry counter and fetches again;
- if the cursor did not advance, it retries up to `max_empty_retries` and then raises `SyncGapError`.

The empty-page branch is the off-by-one fix. The no-progress branch is the safety valve: a server that keeps returning the same page below an observed hint cannot eventually satisfy the high-water mark, so the client fails loudly instead of looping. The unit test `test_off_by_one_empty_page_then_hint_fetches_again` covers the first; `test_empty_history_below_hint_exhausts_retries` and `test_history_stall_below_hint_high_water_raises` cover the second ([F2.2.md:33](../engineering/evidence/F2.2.md#L33)).

### 9.3 Callback before cursor

`_commit_one` delivers the message to `on_message` **before** it appends to `messages` or advances the cursor ([messaging.py:1009-1040](../../sdk/python/messaging.py#L1009-L1040)). If the callback raises, the cursor is not advanced, the message is not recorded, and a buffered sender ACK for that sequence is not popped. The client can retry the same sequence without skipping an undelivered message. After the callback returns, the code rechecks `seq == cursor + 1` because another thread may have advanced the cursor while the callback ran; if it has, the message is not applied twice.

A reentrancy guard runs the other way too. `catch_up` and `record_sent_message` raise `RuntimeError` if called from inside `on_message`; the callback must not recursively drive the syncer ([messaging.py:920-923](../../sdk/python/messaging.py#L920-L923), [messaging.py:1044-1049](../../sdk/python/messaging.py#L1044-L1049)). The test `test_reentrant_callback_and_pending_ack_cleared_on_history_commit` covers the guard and the pending-ACK cleanup.

### 9.4 Hint before ACK

A sender's own `POST /messages` ACK can race its live hint. The hint may arrive first, advance the cursor to `s`, and then the HTTP response returns `seq: s`. The client must not apply the same message twice. `record_sent_message` handles three cases ([messaging.py:1044-1062](../../sdk/python/messaging.py#L1044-L1062)):

- `s <= cursor`: the hint or a rendered page already delivered it; return `False` and discard any pending ACK.
- `s == cursor + 1`: apply it contiguously through `_apply_contiguous`, which uses the same message-ID dedup and callback-before-cursor logic.
- `s > cursor + 1`: another sender may own the missing sequence; buffer the ACK in `pending_sender_acks` and call `catch_up()` first. Never jump the cursor to `s`.

The integration test makes this real. It holds the HTTP ACK for `seq=4` on a background thread until the live hint has advanced the syncer's cursor to `4`, then releases the ACK. `record_sent_message(m4)` returns `False` and does not duplicate the message ([integration.py:3620-3643](../../tests/integration.py#L3620-L3643)). It then commits concurrent `seq=5` from another sender and `seq=6` from the reader; `record_sent_message(m6)` fetches the missing `seq=5` before advancing to `6`, and the final sequence is exactly `[1, 2, 3, 4, 5, 6]` with six unique IDs ([integration.py:3645-3656](../../tests/integration.py#L3645-L3656)).

### 9.5 Out-of-order hints and history gaps

Hints can arrive out of order because two workers can publish different outbox rows concurrently. The edge does not reorder them; it forwards each valid hint as it arrives. `_on_hint` records the `event_id`, updates `max_hint_seq`, and notifies only if `seq > cursor` ([messaging.py:894-909](../../sdk/python/messaging.py#L894-L909)). The catch-up loop then applies canonical history in `seq` order. A hint at or below the cursor is already applied and causes no HTTP fetch. A hint above the cursor triggers a fetch even if the page is empty.

The integration test starts a syncer on an empty room, commits messages `1..3`, publishes hint `3` then hint `2`, and observes contiguous history `[1, 2, 3]` with `max_hint_seq >= 3` ([integration.py:3595-3618](../../tests/integration.py#L3595-L3618)). The edge's own dedup ring is a short-window optimization; the client's `seen_event_ids` ring is also bounded at `256` ([messaging.py:757-763](../../sdk/python/messaging.py#L757-L763), [messaging.py:911-916](../../sdk/python/messaging.py#L911-L916)). A duplicate older than the ring is still harmless because `seen_message_ids` and the contiguous cursor deduplicate the rendered messages.

### 9.6 Reconnect policy

`wait_for_seq` reconnects with exponential backoff and equal jitter: `cap = min(backoff_max, backoff_base * 2^min(attempt, 30))`, delay uniform in `[cap/2, cap]` ([messaging.py:1126-1137](../../sdk/python/messaging.py#L1126-L1137)). Every reconnect calls the token provider for a fresh credential. The policy is code-aware ([messaging.py:1175-1183](../../sdk/python/messaging.py#L1175-L1183)):

- `4401` requires renewal before reconnecting. If the provider returns the same token that just expired, `_open_connection` raises a `stale_token` marker and the loop stops instead of hammering the edge with the same dead credential ([messaging.py:812-819](../../sdk/python/messaging.py#L812-L819), [messaging.py:1154-1160](../../sdk/python/messaging.py#L1154-L1160)).
- `1012`, `4409`, `4429`, `4503`, and transport loss reconnect with backoff after any required history resync.
- `4403` and `4408` are terminal for the current client state. Retrying the same state cannot succeed; the client must fix the token, scope, room, or frame.

`close()` is deliberately non-blocking. It tries to acquire the write lock for at most `0.2s`, sends a best-effort close frame with `MSG_DONTWAIT` on a non-TLS socket or a `0.2s` timeout on TLS, and always tears down the raw socket ([messaging.py:403-456](../../sdk/python/messaging.py#L403-L456)). A thread stuck in `sendall` cannot make `close()` hang forever; the test `test_close_does_not_hang_when_write_lock_held` covers exactly that.

**Invariant E8.** The client persists the highest contiguous rendered `seq`, reconnects with a fresh credential, and pages history while `len(page) == limit` or `max_hint_seq > cursor`. It applies only `seq == cursor + 1`, advances the cursor contiguously, and stops only when the page is short and no hint is ahead. `on_message` runs before the cursor advance and a reentrancy guard prevents recursive catch-up. `record_sent_message` never jumps the cursor: `s <= cursor` is a duplicate, `s == cursor + 1` applies, and `s > cursor + 1` buffers and fetches the gap first. Reconnect uses equal jitter and a fresh token; `4401` stops on an unchanged token; `4403` and `4408` are terminal.

## 10. The invariants, stated exactly

| ID | Invariant | Primary enforcement |
| --- | --- | --- |
| E1 | Authentication is one bounded first text frame over TLS, never a URL, header, subprotocol, or cookie. `Origin` is absent or exactly one canonical allowlist entry. Fixed close codes and reasons. | [session.go:259-346](../../internal/edge/session.go#L259-L346), [server.go:110-145](../../internal/edge/server.go#L110-L145), [config.go:100-154](../../internal/edge/config.go#L100-L154) |
| E2 | The socket carries a typed envelope around seven-field Hint v1 only. Bodies and canonical order stay on authorized HTTP history. The edge is read-only. | [hint.go:29-116](../../internal/broker/hint.go#L29-L116), [protocol.md:137-147](../contracts/protocol.md#L137-L147), [integration.py:3153-3168](../../tests/integration.py#L3153-L3168) |
| E3 | Six-step admission: strict frame, verify, `IsMember` #1, `SUBSCRIBE` ACK plus buffering, `IsMember` #2, `ready` and `activate`. A denial at or before step 3 opens zero Redis subscriptions. | [session.go:171-238](../../internal/edge/session.go#L171-L238), [edge_test.go:482-606](../../internal/edge/edge_test.go#L482-L606) |
| E4 | Per-dispatch `IsMember` before every hint write, plus an idle sweep anchored to `lastCheckStartedAt`. `4403` for revocation, `4401` for expiry, `4503` for database failure. Role changes keep the socket. | [session.go:240-252](../../internal/edge/session.go#L240-L252), [session.go:516-632](../../internal/edge/session.go#L516-L632), [membership.go:5-17](../../internal/storage/membership.go#L5-L17) |
| E5 | One writer, in-flight-inclusive `256`-hint or `64 KiB` queue, `10s` write deadline clamped by expiry and drain, `4409` or transport drop on slow consumption, `256`-entry dedup ring, `30s`/`10s` heartbeat. | [session.go:348-461](../../internal/edge/session.go#L348-L461), [session.go:516-677](../../internal/edge/session.go#L516-L677), [edge_test.go:1379-1444](../../internal/edge/edge_test.go#L1379-L1444) |
| E6 | Dedicated non-pooled RESP2 subscriber, exact frame grammar, subscribed-mode `PING`/`["pong", nonce]` keepalive, nil-UUID canary readiness, read-only `edge` ACL, API remains Redis-free. | [pubsub.go:104-320](../../internal/broker/pubsub.go#L104-L320), [server.go:311-352](../../internal/edge/server.go#L311-L352), [compose.yaml:50-54](../../compose.yaml#L50-L54) |
| E7 | Bounded drain: unready, seal admission, `1012`, discard queued hints, force-close at the cutoff, record `messaging_ws_drain_seconds`, operations listener last, exit inside `15s`. | [server.go:241-309](../../internal/edge/server.go#L241-L309), [main.go:601-626](../../cmd/messaging/main.go#L601-L626), [compose.yaml:98-101](../../compose.yaml#L98-L101) |
| E8 | Client catch-up: `len(page) == limit || max_hint_seq > cursor`, contiguous `seq`, callback before cursor, hint-before-ACK safety, equal-jitter reconnect, unchanged-token stop on `4401`, terminal `4403`/`4408`. | [messaging.py:920-1183](../../sdk/python/messaging.py#L920-L1183), [integration.py:3595-3656](../../tests/integration.py#L3595-L3656) |

## 11. Five diagrams

### 11.1 The F2.2 trust boundaries

Read the arrows. The socket path touches the edge, PostgreSQL for membership, and Redis for hints; it never touches a message body. The API commits the message, the outbox row, and the canonical history; the worker publishes the hint; the client fetches the body over HTTP.

```mermaid
flowchart LR
    C["Clients: browser, agent, mobile"] -->|"GET /v1/ws then auth frame"| E["messaging edge: WS 8092 and ops 8093"]
    K["PUBLIC_KEYS_FILE"] -->|"local VerifyAt"| E
    E -->|"IsMember and schema v4 check"| DB[("PostgreSQL 15.16: schema v4")]
    E -->|"SUBSCRIBE Hint v1"| R["Redis 8.6.1: edge ACL read-only"]
    W["messaging worker"] -->|"PUBLISH Hint v1"| R
    W -->|"claim, mark, retry"| DB
    A["HTTP API: no Redis client"] -->|"commit message and outbox"| DB
    C -->|"authorized history fetch"| A
    A -->|"canonical messages"| C
    O["Operators"] -->|"healthz, readyz, metrics"| E
    subgraph TRUST["Trust boundary: socket carries hints, never bodies"]
        E
        R
    end
    subgraph TRUTH["Source of truth: PostgreSQL"]
        DB
        A
    end
```

The edge's Redis arrow is read-only and app-scoped. The worker's Redis arrow is publish-only. The API has no Redis arrow at all. That is the F2.2 shape: three processes, two Redis permissions, one source of truth.

### 11.2 The six-step admission and the pre-`ready` buffer

This is the shape of `admit` ([session.go:171-238](../../internal/edge/session.go#L171-L238)) and `TestHintsBufferedBeforeReady` ([edge_test.go:570-606](../../internal/edge/edge_test.go#L570-L606)).

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant E as Edge session
    participant DB as PostgreSQL
    participant R as Redis

    C->>E: WebSocket upgrade with no query and a checked Origin
    C->>E: auth frame within 5 seconds
    E->>E: strict JSON, 4096 bytes, UTF-8, UUID
    E->>E: VerifyAt, history scope, effectiveExpiry
    E->>DB: IsMember check 1
    DB-->>E: member
    E->>R: SUBSCRIBE channel
    R-->>E: subscribe ACK count 1
    E->>E: start the hint reader and bounded buffer
    R-->>E: hint published after subscribe ACK
    E->>E: queue hint in pre-ready buffer
    E->>DB: IsMember check 2 plus expiry and drain checks
    DB-->>E: member
    E->>C: ready frame
    E->>E: activate, pending becomes ready
    E->>DB: per-dispatch IsMember for buffered hint
    DB-->>E: member
    E->>C: hint frame
    Note over E,DB: A denial at check 1 opens zero Redis subscriptions
    Note over E,R: A hint published after the ACK is buffered before ready and dispatched after activate
```

The order is the guarantee. If the reader started after `ready`, the hint in the middle of this diagram would be lost. If check 2 ran before `SUBSCRIBE`, a removal during the subscribe would be invisible. If check 1 ran after `SUBSCRIBE`, an unauthorized probe would dial Redis.

### 11.3 The per-socket state machine

The conceptual lifecycle states are `Reserved`, `Authenticating`, `Pending`, `Ready`, `Checking`, `Slow`, `Draining`, and `Closed` (tracked across session and server fields `active`, `terminal`, `forced`, `draining`, and `checking` rather than a single enum). `Checking` is transient: it is the per-dispatch or idle-sweep state between `Ready` and either another `Ready` or a terminal close.

```mermaid
stateDiagram-v2
    state "Reserved: capacity and session slot" as Reserved
    state "Authenticating: first-frame deadline" as Authenticating
    state "Admitted pending: IsMember and SUBSCRIBE" as Pending
    state "Ready: single writer loop" as Ready
    state "Checking: per-dispatch or idle sweep" as Checking
    state "Slow consumer: queue overflow" as Slow
    state "Draining: 1012 service restart" as Draining
    state "Closed: terminal code" as Closed

    [*] --> Reserved: reserve capacity
    Reserved --> Authenticating: HTTP upgrade
    Authenticating --> Pending: auth frame valid
    Authenticating --> Closed: 4401 or 4408
    Pending --> Ready: check 2, ready write, activate
    Pending --> Closed: 4403 or 4503
    Ready --> Checking: hint queued or 15s sweep
    Checking --> Ready: member and hint written
    Checking --> Closed: 4403 revocation or 4503 database error
    Checking --> Slow: queue overflow cancels check
    Checking --> Draining: drain signal
    Ready --> Closed: 4401 expiry
    Checking --> Closed: 4401 expiry
    Ready --> Slow: queue or write bound exceeded
    Slow --> Closed: 4409 or transport drop
    Ready --> Draining: drain signal
    Pending --> Draining: drain signal
    Authenticating --> Draining: drain signal
    Draining --> Closed: 1012 service restart
```

The two interesting edges are `Checking --> Closed: 4403` and `Ready --> Slow: queue or write bound exceeded`. The first is authorization, not connectivity. The second is capacity, not authorization. A client should react differently: `4403` is terminal for the current token and room; `4409` requires a history resync and then a reconnect.

### 11.4 Reconnect and missed-hint catch-up

This is the client-owned recovery path ([messaging.py:920-960](../../sdk/python/messaging.py#L920-L960), [protocol.md:191-195](../contracts/protocol.md#L191-L195)).

```mermaid
sequenceDiagram
    autonumber
    participant CL as Client RoomSyncer
    participant E as Edge
    participant DB as PostgreSQL
    participant API as HTTP API

    CL->>E: reconnect with a fresh token
    E->>DB: two-sided admission
    E-->>CL: ready
    CL->>CL: buffer hints and track max_hint_seq
    CL->>API: GET messages after cursor
    API-->>CL: page of canonical messages
    alt page is full or a hint is ahead
        CL->>API: fetch the next page
    else page is short and no hint is ahead
        CL->>CL: stop paging
    end
    CL->>CL: apply only seq equals cursor plus 1
    Note over CL,E: hint seq 11 triggers a fetch at cursor 10 even when the page was empty
```

The edge does not proxy bodies and does not know the client's cursor. The client can be offline for an hour, reconnect, and reconstruct the contiguous prefix from history. The hint is an optimization for latency, not a delivery guarantee.

### 11.5 Hint before ACK and concurrent sequences

This combines the real hint-before-ACK ordering and the concurrent-`seq` case from `test_edge_duplicate_out_of_order_and_hint_before_ack` ([integration.py:3620-3656](../../tests/integration.py#L3620-L3656)).

```mermaid
sequenceDiagram
    autonumber
    participant S as Self sender thread
    participant O as Other sender
    participant API as HTTP API
    participant W as Outbox worker
    participant R as Redis
    participant E as Edge
    participant CL as RoomSyncer

    S->>API: POST message with client_key
    API->>API: commit seq 4
    par hint path
        W->>R: PUBLISH Hint v1 seq 4
        R-->>E: message Hint v1 seq 4
        E->>CL: hint seq 4
        CL->>CL: catch up and advance cursor to 4
    and ACK path
        API-->>S: HTTP ACK seq 4 delayed
        S->>CL: record_sent_message seq 4
        CL->>CL: seq is not greater than cursor, return False
    end
    O->>API: commit seq 5
    S->>API: commit seq 6
    S->>CL: record_sent_message seq 6
    CL->>API: fetch after cursor to fill seq 5
    CL->>CL: advance to 5 then 6
```

The lesson is not "hints always beat ACKs." It is that either order is legal, and the client must converge on the same contiguous history. The edge does not order; the client does not guess.

## 12. Annotated code-reading tour

Read this section with the files open at `b506005`. Each stop names the exact range, the question the code answers, and the trap it closes.

### 12.1 `internal/broker/hint.go` and `pubsub.go`: the narrow wire

`hint.go` is short enough to read in one sitting:

- Constants: schema version `1`, the only event type, the timestamp layout, and the channel prefix/separator ([hint.go:15-21](../../internal/broker/hint.go#L15-L21)).
- The app grammar is the same `^[A-Za-z0-9._-]{1,128}$` used by the migration and the ACL pattern ([hint.go:23-27](../../internal/broker/hint.go#L23-L27)).
- The `Hint` struct is the seven-field contract ([hint.go:29-37](../../internal/broker/hint.go#L29-L37)).
- `Channel` validates before concatenating ([hint.go:39-44](../../internal/broker/hint.go#L39-L44)).
- `EncodeHint` rejects a zero time and a year outside `0000..9999`, lowercases the UUIDs, formats UTC microseconds, and marshals the struct ([hint.go:46-60](../../internal/broker/hint.go#L46-L60)).
- `DecodeHint` is the defensive parser the edge uses on every broker frame ([hint.go:62-116](../../internal/broker/hint.go#L62-L116)).

The trap in `DecodeHint` is that it does not unmarshal into the struct directly. A direct `json.Unmarshal` would accept duplicate keys (last one wins) and unknown fields, and it would not enforce canonical lowercase UUIDs or the exact timestamp round-trip. The token walker rejects all of those, plus a non-integer or out-of-range `seq` and a schema version or event type that is not exact. That is why a malformed broker payload closes `4503` instead of being forwarded to a client.

`pubsub.go` is the only file in the package with Pub/Sub network code:

- The `Subscription` interface has one `Receive` caller and a concurrent `Close` ([pubsub.go:14-18](../../internal/broker/pubsub.go#L14-L18)).
- The `Subscriber` interface is `Subscribe`, `CheckSubscribe`, `Close` ([pubsub.go:20-24](../../internal/broker/pubsub.go#L20-L24)).
- `redisSubscription` holds the socket, channel, keepalive state, and two close-once guards ([pubsub.go:28-40](../../internal/broker/pubsub.go#L28-L40)).
- `withContext` discards the socket on cancellation, including a keepalive write interrupted by cancellation ([pubsub.go:57-93](../../internal/broker/pubsub.go#L57-L93)).
- `write` serializes a two-bulk-string command under `writeMu` ([pubsub.go:95-102](../../internal/broker/pubsub.go#L95-L102)).
- `readPubsubFrame` bounds the array arity to 0..4 and each element to the publisher's line/bulk limits ([pubsub.go:104-136](../../internal/broker/pubsub.go#L104-L136)).
- `SubscribeWithKeepalive` validates the channel and ping configuration, then calls `subscribe` ([pubsub.go:157-180](../../internal/broker/pubsub.go#L157-L180)).
- `subscribe` takes a fresh socket, authenticates, subscribes, and requires the exact ACK ([pubsub.go:182-220](../../internal/broker/pubsub.go#L182-L220)).
- `nextFrame` and `Receive` implement the subscribed-mode PING and pong state machine ([pubsub.go:222-284](../../internal/broker/pubsub.go#L222-L284)).
- `CheckSubscribe` is the nil-UUID canary ([pubsub.go:286-320](../../internal/broker/pubsub.go#L286-L320)).

The trap in `withContext` is subtle: a canceled operation may leave a partial RESP frame in the buffer. The code discards the socket rather than trying to resynchronize. A partial frame is indistinguishable from a protocol error without a full parser, and a subscription socket has no request/response boundary to recover to.

### 12.2 `internal/storage/membership.go` and `internal/identity/identity.go`: the two facts

`IsMember` is one statement ([membership.go:5-17](../../internal/storage/membership.go#L5-L17)). It rejects a nil database and a malformed conversation UUID before dialing, then runs `SELECT EXISTS` bound by `app`, `conversation`, and `principal`. It does not join `conversations`, so a missing room and a non-member look the same: `false, nil`. That is exactly what the uniform `4403` needs.

`identity.go` is the credential policy:

- `Audience` and `MaxLifetime` are constants ([identity.go:17-18](../../internal/identity/identity.go#L17-L18)).
- `ClockLeeway` is `5s` ([identity.go:20-21](../../internal/identity/identity.go#L20-L21)).
- `Principal.Valid` accepts `human`, `agent`, and `service` with the app-name grammar ([identity.go:25-33](../../internal/identity/identity.go#L25-L33)).
- `Claims.Allows` is an exact whitespace split, not a substring match ([identity.go:42-53](../../internal/identity/identity.go#L42-L53)).
- `Load` validates the issuer, app, keyring, kid grammar, and Ed25519 key size ([identity.go:60-81](../../internal/identity/identity.go#L60-L81)).
- `VerifyAt` is the single-instant verifier ([identity.go:86-102](../../internal/identity/identity.go#L86-L102)).

The trap in `VerifyAt` is the post-parse check. The JWT library validates signature, algorithm, issuer, audience, expiry, and issued-at, but the code still checks `len(c.Audience) == 1`, `c.App == v.app`, principal validity, `exp > iat`, and `exp - iat <= 10m`. A library default alone would not enforce the single-audience or maximum-lifetime rules. `VerifyAt` is also the reason the edge and HTTP use the same five-second leeway; `effectiveExpiry` is not a second policy, it is the same policy expressed as a wall-clock deadline.

### 12.3 `internal/edge/config.go`: the origin boundary

- `Config` is the full edge configuration ([config.go:20-36](../../internal/edge/config.go#L20-L36)).
- `DefaultConfig` is the operational baseline: `1000` connections, `128` pending, `5s` admission, `15s` revalidation, `2s` revalidation timeout, `2s` subscribe timeout, `256` hints, `65536` bytes, `10s` write, `30s` ping, `10s` pong, `10s` drain, `1s` ready ([config.go:38-55](../../internal/edge/config.go#L38-L55)).
- `Validate` enforces every range and cross-field rule ([config.go:57-98](../../internal/edge/config.go#L57-L98)).
- `ParseAllowedOrigins` splits, trims, canonicalizes, and deduplicates ([config.go:100-117](../../internal/edge/config.go#L100-L117)).
- `canonicalOrigin` is the exact grammar: scheme `http`/`https`, bracketed IPv6 or hostname, optional port with no leading zero and `1..65535`, no path/query/fragment/userinfo/wildcard ([config.go:119-154](../../internal/edge/config.go#L119-L154)).

The trap is the default. An empty `WS_ALLOWED_ORIGINS` does not mean "allow all"; it means "deny every present `Origin`." A browser deployment must set the exact origin. A native SDK can omit `Origin`. The test `TestConfigAndOriginParsing` covers the canonical forms and the invalid ports ([edge_test.go:292-346](../../internal/edge/edge_test.go#L292-L346)).

### 12.4 `internal/edge/session.go`: the whole per-socket machine

This is the longest file in the chapter. Read it in six passes.

**Pass 1: the vocabulary.** Close codes and fixed reasons ([session.go:23-53](../../internal/edge/session.go#L23-L53)). The `session` struct separates long-lived fields (`server`, `ctx`, `wake`, `workers`) from mutable state under `mu` (`raw`, `forced`, `terminal`, `queue`, heartbeat); `active` is protected by `Server.mu` instead ([session.go:55-76](../../internal/edge/session.go#L55-L76)). `newSession` creates a context that the whole session shares ([session.go:78-81](../../internal/edge/session.go#L78-L81)).

**Pass 2: lifecycle.** `attach` records the raw TCP connection at hijack time; `forceClose` closes it even during the handshake response ([session.go:83-101](../../internal/edge/session.go#L83-L101)). `stop` is the single terminal transition: it records the first reason, cancels the context, wakes a pending read on a restart, and notifies the writer ([session.go:110-123](../../internal/edge/session.go#L110-L123)). `terminalStatus` lets a drain override any other reason with `serviceRestart` ([session.go:125-132](../../internal/edge/session.go#L125-L132)).

**Pass 3: serve and admit.** `serve` sets `SetReadLimit(0)`, installs the close/ping/pong handlers, and defers cancel/subscription-close/close-frame/connection-close/worker-join ([session.go:134-161](../../internal/edge/session.go#L134-L161)). `admit` is the six-step sequence ([session.go:171-238](../../internal/edge/session.go#L171-L238)). `isMember` bounds the query with `RevalidationTimeout` ([session.go:240-252](../../internal/edge/session.go#L240-L252)).

**Pass 4: the auth frame.** `readAuth` sets the admission read deadline, requires a text frame, reads at most `4097` bytes, parses the strict object, checks `type`, the credential's presence, and the UUID, and lowercases the conversation ([session.go:259-293](../../internal/edge/session.go#L259-L293)). `admissionReadError` maps a read-limit error to `invalidFrame`, a timeout to `admissionTimeout`, a peer close to `normalClose`, and everything else to `transportEnded` ([session.go:295-308](../../internal/edge/session.go#L295-L308)). `strictObject` is the token walker ([session.go:310-346](../../internal/edge/session.go#L310-L346)).

**Pass 5: the queue.** `outboundQueue` is the ring; `push` is in-flight-inclusive; `pop` marks in-flight; `completeInFlight` clears it; `closeSubscription` is once-only ([session.go:348-395](../../internal/edge/session.go#L348-L395)). `receiveHints` is the producer: receive, decode, check app and room, deduplicate, marshal, push, update the ring, notify ([session.go:397-461](../../internal/edge/session.go#L397-L461)). The overflow branch clears the queue, sets `slowConsumer`, records the close, cancels, and closes the subscription ([session.go:438-453](../../internal/edge/session.go#L438-L453)).

**Pass 6: the writer.** `receivePing`/`receivePong` only mutate heartbeat state ([session.go:463-486](../../internal/edge/session.go#L463-L486)). `readClient` turns any post-`ready` data frame into `invalidFrame` and a peer close into `normalClose` ([session.go:488-500](../../internal/edge/session.go#L488-L500)). `revalidate` starts one bounded check and sends the result ([session.go:502-514](../../internal/edge/session.go#L502-L514)). `run` is the state machine: terminal check, pong deadline, expiry, heartbeat, check result, dispatch write, idle sweep, timer ([session.go:516-632](../../internal/edge/session.go#L516-L632)). `writeText` is the final gate ([session.go:651-677](../../internal/edge/session.go#L651-L677)); `writeClose` is the one close-frame writer ([session.go:683-688](../../internal/edge/session.go#L683-L688)).

The most important line in `run` is the dispatch check at [session.go:602-615](../../internal/edge/session.go#L602-L615). The code pops a hint only when no check is in flight; if a hint is available or the sweep is due, it records `lastCheck = s.now()`, sets `checking = true`, and starts `revalidate`. It does not write until the result arrives. That is the per-dispatch authorization.

The second most important line is the write gate at [session.go:651-660](../../internal/edge/session.go#L651-L660). It rechecks the terminal status and expiry after the membership check. A drain or expiry that lands between the check and the write wins.

### 12.5 `internal/edge/server.go`: admission capacity, readiness, and drain

- `Verifier`, `MembershipStore`, `Subscription`, and `Subscriber` are the four dependencies ([server.go:24-40](../../internal/edge/server.go#L24-L40)).
- `overCapacityLimit = 32` bounds the upgrade-and-close path ([server.go:42](../../internal/edge/server.go#L42)).
- `Server` contains the config, origin set, dependencies, session map, counters, drain state, readiness state, and the nine metrics ([server.go:44-78](../../internal/edge/server.go#L44-L78)).
- `New` validates the config and dependencies, canonicalizes the origin set, and builds the upgrader with compression off and `CheckOrigin: true` ([server.go:80-108](../../internal/edge/server.go#L80-L108)).
- `WSHandler` is the pre-upgrade guard ([server.go:110-132](../../internal/edge/server.go#L110-L132)); `originAllowed` is the exact rule ([server.go:134-145](../../internal/edge/server.go#L134-L145)).
- `upgrade` reserves capacity, upgrades, handles the over-capacity `4429` path, and serves ([server.go:147-172](../../internal/edge/server.go#L147-L172)).
- `upgradeResponse` captures the hijacked TCP connection so drain can interrupt a handshake ([server.go:174-187](../../internal/edge/server.go#L174-L187)).
- `reserve`, `activate`, and `release` are the capacity arithmetic ([server.go:189-239](../../internal/edge/server.go#L189-L239)).
- `Drain` is the bounded shutdown ([server.go:241-309](../../internal/edge/server.go#L241-L309)).
- `ready` is the singleflight canary check ([server.go:311-352](../../internal/edge/server.go#L311-L352)).
- `OpsHandler` and `writeMetrics` are the operational surface ([server.go:354-397](../../internal/edge/server.go#L354-L397)).

The trap in `reserve` is that it counts `total` and `pending` before the upgrade, and the pending slot is released only when admission ends. An upgrade that fails after reserving capacity must release it; the `defer s.release(x)` in `upgrade` does. The over-capacity path is a separate counter, not a pending slot; it exists so the edge can still send `4429` instead of silently refusing the TCP connection.

The trap in `Drain` is the lock split described in Act V. It copies the session slice under `s.mu`, releases the lock, and only then signals each session. Holding `s.mu` while `x.stop` took `x.mu` would add a nested lock order that no current path needs; a future path that took `x.mu` and then `s.mu` could then deadlock. The snapshot is also why new sessions cannot slip into the drain: `draining` is already true, so `reserve` returns nil and `WSHandler` returns `503`.

### 12.6 `cmd/messaging/main.go`: the third subcommand

- The edge pool defaults are `12` open and `4` idle ([main.go:39-40](../../cmd/messaging/main.go#L39-L40)).
- The edge config carries the two listen addresses, Redis config, `edge.Config`, issuer, public keys, and broker keepalive ([main.go:72-81](../../cmd/messaging/main.go#L72-L81)).
- `parseEdgeConfig` validates the WS and ops addresses, rejects a conflict, parses Redis, validates the app, applies the `edge.Config` defaults and overrides, validates, parses `WS_BROKER_PING_INTERVAL`/`WS_BROKER_PONG_TIMEOUT`, and returns ([main.go:221-332](../../cmd/messaging/main.go#L221-L332)).
- `listenAddrsConflict` canonicalizes IP literals and treats `0.0.0.0`/`::` as wildcards ([main.go:192-219](../../cmd/messaging/main.go#L192-L219)).
- `edgeSubscriber` adapts the broker client to the edge interface ([main.go:507-521](../../cmd/messaging/main.go#L507-L521)).
- `runEdge` is the lifecycle: parse, load identity, check schema v4, build the Redis client, construct the server, build the WS and ops servers, listen, serve, drain, shut down ops last ([main.go:523-641](../../cmd/messaging/main.go#L523-L641)).
- `run` selects the mode and the `12/4` pool before `sql.Open` ([main.go:643-679](../../cmd/messaging/main.go#L643-L679)).

The trap in `runEdge` is the order. The schema check happens before the Redis client is constructed, so a schema-mismatched edge fails with `unsupported_schema` instead of opening a broker connection. The WS listener is stopped concurrently with `Drain`, so `/readyz` flips immediately even if a non-upgraded HTTP request is slow. The ops listener is shut down last, so the drain metric is observable through the drain.

### 12.7 `compose.yaml`, `Makefile`, and the scripts

- The engine anchor is read-only, capability-dropped, `no-new-privileges`, and has the database URL with `sslmode=disable&connect_timeout=5` ([compose.yaml:1-12](../../compose.yaml#L1-L12)).
- Redis is non-root, read-only, `tmpfs`-backed, without a host port, with `default off` and the four ACL users ([compose.yaml:28-60](../../compose.yaml#L28-L60)).
- The API publishes `127.0.0.1:${MESSAGING_PORT:-18094}:8090` and has no `REDIS_URL` ([compose.yaml:67-81](../../compose.yaml#L67-L81)).
- The worker publishes `127.0.0.1:${MESSAGING_WORKER_PORT:-18095}:8091`, uses the `worker` Redis URL, and has a `12s` stop grace ([compose.yaml:82-97](../../compose.yaml#L82-L97)).
- The edge publishes `127.0.0.1:${MESSAGING_EDGE_WS_PORT:-18096}:8092` and `127.0.0.1:${MESSAGING_EDGE_OPS_PORT:-18097}:8093`, uses the `edge` Redis URL, and has a `15s` stop grace ([compose.yaml:98-119](../../compose.yaml#L98-L119)).
- `make up` builds and starts `api worker edge`; `make down` stops; `make reset` removes the volume; `make smoke` runs the three-pass smoke; `make verify` runs check, prepare, and the sentinel-guarded verifier ([Makefile:10-29](../../Makefile#L10-L29)).
- `prepare.sh` creates five independent 24-byte hex secrets with `umask 077`, mode `600`, backfills the three Redis variables for an existing environment, and builds the static Linux binary ([prepare.sh:1-33](../../scripts/prepare.sh#L1-L33)).
- `verify.sh` allocates a random `msg-f0-*` project, binds all four host ports to `0`, installs a sentinel and cleanup trap, starts `api worker edge`, extracts the four ports, runs smoke, the SDK unit tests, and the integration suite ([verify.sh:1-50](../../scripts/verify.sh#L1-L50)).
- `smoke.py` derives the four service ports, waits for the edge, starts a `RoomSyncer` at cursor `1`, sends `seq=2`, and asserts `max_hint_seq >= 2` and the exact message ([smoke.py:54-63](../../scripts/smoke.py#L54-L63), [smoke.py:130-142](../../scripts/smoke.py#L130-L142)).

The secret count is worth noticing. F2.1 had four secrets; F2.2 adds `REDIS_EDGE_PASSWORD`. `testedge` deliberately shares `REDIS_TEST_PASSWORD` with `testsub`, because both are verifier identities, not production identities. The edge never receives the worker password. The worker never receives the edge password. The API receives neither.

### 12.8 `sdk/python/messaging.py`: the pure-stdlib client

The SDK remains 100% standard library. There is no third-party WebSocket package.

- Close-code constants and the RFC 6455 limits ([messaging.py:20-44](../../sdk/python/messaging.py#L20-L44)).
- `WebSocketConnection.connect` does the HTTP/1.1 upgrade: scheme/host validation, bare-query preservation, optional `SO_RCVBUF` before connect, `Sec-WebSocket-Key`, `Sec-WebSocket-Accept` validation, and bounded handshake response ([messaging.py:221-335](../../sdk/python/messaging.py#L221-L335)).
- `_encode_frame` masks every client frame and bounds control-frame payloads to 125 bytes ([messaging.py:361-376](../../sdk/python/messaging.py#L361-L376)).
- `close` is bounded and non-blocking ([messaging.py:403-456](../../sdk/python/messaging.py#L403-L456)).
- `recv_raw_frame` rejects reserved bits, masked server frames, unknown opcodes, fragmented control frames, invalid 64-bit lengths, and frames above 64 MiB ([messaging.py:484-518](../../sdk/python/messaging.py#L484-L518)).
- `recv_frame` assembles fragments, enforces the message limit, auto-pongs, and handles close frames with reserved-code replacement ([messaging.py:520-594](../../sdk/python/messaging.py#L520-L594)).
- `_read_error_body` bounds an upgrade-error body so a keep-alive response cannot stall the caller ([messaging.py:618-638](../../sdk/python/messaging.py#L618-L638)).
- `LiveSubscription.open` sends the auth frame and waits for exactly `{"type":"ready"}`, rejecting a hint before `ready` ([messaging.py:651-684](../../sdk/python/messaging.py#L651-L684)).
- `LiveSubscription.recv_hint` validates the exact envelope and all seven fields, including the canonical UUIDs, the timestamp round-trip, and the `int64` sequence ([messaging.py:693-731](../../sdk/python/messaging.py#L693-L731)).
- `RoomSyncer` owns the cursor, the event-ID ring, the pending sender ACKs, the reader thread, the catch-up loop, and the reconnect policy ([messaging.py:737-1183](../../sdk/python/messaging.py#L737-L1183)).

The trap in `LiveSubscription` is that `ready` is not enough. A server that sends a hint before `ready` is violating the contract; the client raises instead of accepting a pre-admission frame. The trap in `recv_hint` is that `event_id` and `conversation_id` must be canonical lowercase; an uppercase UUID is rejected rather than normalized, because normalization would hide a server bug.

The trap in `RoomSyncer._commit_one` is the order of operations. The callback runs first without the state lock; then the code reacquires `_cond`, rechecks that the sequence is still `cursor + 1`, appends the message, and advances the cursor. If the callback is slow, another thread can still observe the old cursor; that is correct, because the message has not been rendered yet. If the callback raises, the cursor does not move.

### 12.9 `tests/integration.py`: the seven F2.2 tests

The integration suite is a real PostgreSQL, real Redis, real WebSocket suite. The F2.2 class starts at [integration.py:2823](../../tests/integration.py#L2823). The harness helpers are:

- `disposable_edge` starts a scratch edge container with a chosen app, Redis user/password, and environment overrides, publishes ephemeral WS and ops ports, waits for `/readyz`, and removes the container in `finally` ([integration.py:2888-2924](../../tests/integration.py#L2888-L2924)).
- `raw_http`, `assert_rejected_http`, `assert_ws_close`, `close_or_drop`, and `drain_to_close` make the negative assertions explicit ([integration.py:2926-2987](../../tests/integration.py#L2926-L2987)).
- `open_authed`, `assert_auth_close`, and `assert_frame_close` exercise the handshake and the close codes ([integration.py:2989-3025](../../tests/integration.py#L2989-L3025)).
- `recv_edge_hint` and `assert_edge_hint` validate the exact frame shape and sequence ([integration.py:3027-3046](../../tests/integration.py#L3027-L3046)).
- `redis_publish_as_testsub` and `redis_publish_batch_as_testsub` drive the dedup and slow-consumer tests without a worker ([integration.py:3048-3078](../../tests/integration.py#L3048-L3078)).

The seven tests, in the order of the guarantees they establish:

1. **Live delivery, dual identities, direct/group parity, role-change tolerance, ops, and privacy** ([integration.py:3091-3237](../../tests/integration.py#L3091-L3237)). Four sockets (human/agent on a group and a direct room) receive the exact seven-field hint; every forbidden body, key, ID, principal, and token is absent from the raw frame; a manager demotion keeps the socket; history matches; the nine metrics are label-free; the logs leak nothing.
2. **Pre-upgrade rejection, `Origin` fail-closed, strict auth framing, and uniform `4403`** ([integration.py:3239-3385](../../tests/integration.py#L3239-L3385)). The test covers `404`, `405`, query, `Authorization`, subprotocol, unset and configured `Origin`, absent `Origin` with `Cookie`, oversized/binary/duplicate/extra/non-UUID/trailing frames, silent admission timeout, post-`ready` data, malformed/wrong-app/expired tokens, missing scope, non-membership in private/open/direct rooms, unknown room, cross-app room, and the admission metrics.
3. **Per-dispatch revocation, idle-sweep revocation, and open-group rejoin** ([integration.py:3387-3488](../../tests/integration.py#L3387-L3488)). With a 60-second sweep, a send immediately closes the removed and departed sockets `4403` and the keeper receives the hint. With a 400 ms sweep, an idle removed socket closes with no message. A rejoiner catches up `seq=1` and receives live `seq=2`.
4. **Token expiry, renewal, and missed-hint catch-up** ([integration.py:3490-3553](../../tests/integration.py#L3490-L3553)). A two-second token closes `4401` after the effective expiry with zero revocation count; `seq=2` is published while the socket is down; a renewed token reconnects, fetches `seq=2`, and receives live `seq=3`.
5. **Duplicate, out-of-order, and real hint-before-ACK** ([integration.py:3555-3658](../../tests/integration.py#L3555-L3658)). The edge sends exactly `[1, 2]` for a duplicate `1`; a `seq=3` hint triggers contiguous `[1, 2, 3]`; a delayed ACK for `seq=4` returns `False` after the hint; concurrent `seq=5` and self `seq=6` converge on `[1..6]` with six unique IDs.
6. **Connection cap `4429`, slow-consumer `4409`, and resync** ([integration.py:3660-3743](../../tests/integration.py#L3660-L3743)). With a two-connection cap and a two-hint/512-byte queue, a third socket gets `4429`; a stalled reader with `SO_RCVBUF=4096` is closed `4409` or dropped; a fresh syncer recovers `[1..5]`.
7. **Read-only ACL, broker outage, API independence, and graceful `1012` drain** ([integration.py:3745-3878](../../tests/integration.py#L3745-L3878)). The `edge` user can `PING`/`SUBSCRIBE` the demo channel but not `PUBLISH` or another app; a `worker`-credential edge is `200 /healthz` and `503 /readyz`; Redis stop closes sockets `4503` or drops them, flips edge `/readyz` to `503` while API `/readyz` stays `200`, commits and reads a message, then recovers; `docker stop -t 15` sends `1012`, exits `0`, logs `edge_drain`, and leaks no secret or identifier.

The suite is long because the negative cases are the product. A chapter that only quoted the happy path would miss the reason the edge is shaped this way.

## 13. Hands-on local fault drills

These drills run against the disposable local Compose stack. The database and Redis volumes are branch-scoped; the destructive SQL and Redis probes are confined to the lab. Do **not** run `tests/integration.py` against a shared or production database; it is written for the sentinel-guarded disposable verifier. Do not paste real tokens, room IDs, or passwords into shared logs.

### 13.0 Common setup

From the repository root:

```bash
command -v go >/dev/null || export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
make up
export PROJECT="$(make -s project)"
export COMPOSE_PROJECT_NAME="$PROJECT"
dc() { docker compose --env-file .local/dev.env -p "$PROJECT" "$@"; }
export APORT="$(dc port api 8090 | awk -F: '{print $NF}')"
export WPORT="$(dc port worker 8091 | awk -F: '{print $NF}')"
export EWPORT="$(dc port edge 8092 | awk -F: '{print $NF}')"
export EOPORT="$(dc port edge 8093 | awk -F: '{print $NF}')"
export MESSAGING_PORT="$APORT"
export MESSAGING_WORKER_PORT="$WPORT"
export MESSAGING_EDGE_WS_PORT="$EWPORT"
export MESSAGING_EDGE_OPS_PORT="$EOPORT"
export BASE="http://127.0.0.1:$APORT"
export WORKER="http://127.0.0.1:$WPORT"
export EDGE_HTTP="http://127.0.0.1:$EWPORT"
export EDGE_WS="ws://127.0.0.1:$EWPORT/v1/ws"
export EDGE_OPS="http://127.0.0.1:$EOPORT"
curl -fsS "$BASE/readyz" && echo
curl -fsS "$WORKER/readyz" && echo
curl -fsS "$EDGE_OPS/readyz" && echo
```

`make up` builds the image, starts PostgreSQL, runs `migrate`, then starts the API, worker, and edge. `make smoke` is the three-pass end-to-end check. The Compose port and environment definitions are at [compose.yaml:67-119](../../compose.yaml#L67-L119); the Make targets are at [Makefile:10-29](../../Makefile#L10-L29).

The Python helpers mint synthetic tokens with `.local/devissuer` and derive their module-level `BASE` from `MESSAGING_PORT` and `COMPOSE_PROJECT_NAME` ([smoke.py:19-73](../../scripts/smoke.py#L19-L73)). A quick sanity check:

```bash
.local/devissuer token .local/issuer human drill-human "join send history"
```

### 13.1 Drill 1 — probe the upgrade guard, the Origin rule, and the uniform `4403`

This drill proves that the credential cannot ride in the URL, that a present `Origin` fails closed by default, and that a non-member cannot distinguish a private group from an open group, a direct room, or a random UUID.

Start with the pre-upgrade HTTP checks:

```bash
curl -s -i "$EDGE_HTTP/v1/unknown" | head -6
curl -s -i -X POST "$EDGE_HTTP/v1/ws" | head -8

KEY=$(openssl rand -base64 16)
curl -s -i --http1.1 "$EDGE_HTTP/v1/ws?token=secret" \
  -H "Connection: Upgrade" -H "Upgrade: websocket" \
  -H "Sec-WebSocket-Version: 13" -H "Sec-WebSocket-Key: $KEY" | head -8
curl -s -i "$EDGE_HTTP/v1/ws" -H "Origin: https://evil.example.test" | head -8
```

Expected: `404 {"error":"not_found"}`, `405 {"error":"method_not_allowed"}` with `Allow: GET`, `400 {"error":"invalid_request"}` for the query, and `403 {"error":"forbidden"}` for the unlisted `Origin`. Every response has `Cache-Control: no-store`.

Now probe the token and membership classes with the SDK. The script provisions a private managed group, a public open group, and a direct pair, then tries the same outsider token against each plus a random UUID:

```bash
python3 - <<'PY'
import json, os, subprocess, sys, uuid
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import WebSocketConnection, WebSocketClosed

edge_ws = os.environ["EDGE_WS"]
root = os.getcwd()
def token(kind, subject, scopes):
    return subprocess.check_output(
        [f"{root}/.local/devissuer", "token", f"{root}/.local/issuer",
         kind, subject, scopes], text=True).strip()

provisioner = client("service", "drill-edge-admin", "provision")
group = provisioner.provision("group", [
    {"kind": "human", "sub": "drill-member"},
], visibility="private", admission="managed")
open_group = provisioner.provision("group", [
    {"kind": "human", "sub": "drill-member"},
], visibility="public", admission="open")
direct = provisioner.provision("direct", [
    {"kind": "human", "sub": "drill-member"},
    {"kind": "agent", "sub": "drill-peer"},
])
outsider = token("human", "drill-outsider", "join history")
no_scope = token("human", "drill-member", "send")

def attempt(label, credential, room):
    ws = WebSocketConnection.connect(edge_ws, timeout=5)
    try:
        ws.send_text(json.dumps({
            "type": "auth", "credential": credential,
            "conversation_id": room,
        }, separators=(",", ":")))
        try:
            ws.recv_text(timeout=5)
            print(label, "unexpected frame")
        except WebSocketClosed as error:
            print(label, error.code, error.reason)
    finally:
        ws.close()

for label, room in (
    ("private", group), ("open", open_group),
    ("direct", direct), ("unknown", str(uuid.uuid4())),
):
    attempt(label, outsider, room)
attempt("missing-history", no_scope, group)
PY
```

Expected: `4403 not authorized` for all four rooms, and `4403 not authorized` for the missing `history` scope. The same status for a private group, an open group, a direct room, and a random UUID is the anti-oracle property. A `send`-only token is also `4403`, not `4401`: the credential is valid; the scope is missing.

### 13.2 Drill 2 — revocation on dispatch versus the idle sweep

This drill proves the two revalidation paths. The first part removes a member and sends a message; the per-dispatch check closes the socket immediately, even though the idle sweep is still 15 seconds away. The second part removes a different member and sends nothing; the idle sweep closes the socket within 15 seconds.

```bash
python3 - <<'PY'
import json, os, sys, time
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import LiveSubscription, WebSocketClosed

edge_ws = os.environ["EDGE_WS"]
admin = client("service", "drill-revoke-admin", "provision")
management = client("service", "drill-revoke-mgmt", "members:write")
keeper = client("human", "drill-keeper", "join send history")

def provision(members):
    return admin.provision("group", members, visibility="private", admission="managed")

def token_for(kind, subject, scopes):
    from smoke import token
    return token(kind, subject, scopes)

# Part A: per-dispatch revocation.
room_a = provision([
    {"kind": "human", "sub": "drill-keeper"},
    {"kind": "human", "sub": "drill-removed"},
])
removed = LiveSubscription.open(
    edge_ws, token_for("human", "drill-removed", "join history"), room_a)
try:
    management.remove_member(room_a, kind="human", sub="drill-removed")
    keeper.send(room_a, "drill-revoke-dispatch", "after the removal")
    started = time.monotonic()
    try:
        removed.ws.recv_text(timeout=10)
        print("dispatch: unexpected frame")
    except WebSocketClosed as error:
        print("dispatch", error.code, error.reason,
              f"{time.monotonic() - started:.2f}s")
finally:
    removed.close()

# Part B: idle-sweep revocation with no message.
room_b = provision([
    {"kind": "human", "sub": "drill-keeper"},
    {"kind": "human", "sub": "drill-idle"},
])
idle = LiveSubscription.open(
    edge_ws, token_for("human", "drill-idle", "join history"), room_b)
try:
    management.remove_member(room_b, kind="human", sub="drill-idle")
    started = time.monotonic()
    try:
        idle.ws.recv_text(timeout=25)
        print("idle: unexpected frame")
    except WebSocketClosed as error:
        print("idle", error.code, error.reason,
              f"{time.monotonic() - started:.2f}s")
finally:
    idle.close()
PY
```

Expected: `dispatch 4403 not authorized` in well under a second, and `idle 4403 not authorized` at roughly the 15-second sweep. The first line proves the per-dispatch check; the second proves the sweep. If part A waits for the sweep, the dispatch check is not wired before the write. If part B never closes, the sweep is not scheduled.

### 13.3 Drill 3 — short-TTL expiry and missed-hint catch-up

This drill uses a two-second token. The edge accepts it for the remainder of the five-second grace, closes `4401` at `exp + 5s`, and does not count the expiry as a revocation. The client then misses a hint while disconnected, renews the token, catches up through HTTP, and receives the next hint live.

```bash
python3 - <<'PY'
import subprocess, os, sys, time
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import Client, RoomSyncer, WebSocketClosed

root = os.getcwd()
edge_ws = os.environ["EDGE_WS"]
admin = client("service", "drill-expiry-admin", "provision")
sender = client("human", "drill-expiry-sender", "join send history")
room = admin.provision("group", [
    {"kind": "human", "sub": "drill-expiry-reader"},
    {"kind": "human", "sub": "drill-expiry-sender"},
], visibility="private", admission="managed")

def token(ttl):
    return subprocess.check_output(
        [f"{root}/.local/devissuer", "token", "-ttl", ttl,
         f"{root}/.local/issuer", "human", "drill-expiry-reader", "history"],
        text=True).strip()

state = {"token": token("2s")}
reader = Client(os.environ["BASE"], lambda: state["token"])
syncer = RoomSyncer(reader, edge_ws, room, token_provider=lambda: state["token"],
                    cursor=0, timeout=10.0)
with syncer:
    first = sender.send(room, "expiry-1", "before expiry")
    syncer.wait_for_seq(1, timeout=10, reconnect=False)
    print("before expiry", [m["seq"] for m in syncer.messages])
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        if (isinstance(syncer._terminal, WebSocketClosed)
                and syncer._terminal.code == 4401):
            break
        time.sleep(0.25)
    assert (isinstance(syncer._terminal, WebSocketClosed)
            and syncer._terminal.code == 4401), syncer._terminal
    print("expiry", syncer._terminal.code, syncer._terminal.reason)

    missed = sender.send(room, "expiry-2", "while disconnected")
    time.sleep(1.0)  # let the worker publish the hint while the socket is down
    state["token"] = token("5m")
    syncer.wait_for_seq(2, timeout=15, reconnect=True)
    print("caught up", [m["seq"] for m in syncer.messages])
    live = sender.send(room, "expiry-3", "after renewal")
    syncer.wait_for_seq(3, timeout=10, reconnect=False)
    print("live", [m["seq"] for m in syncer.messages],
          "max_hint_seq", syncer.max_hint_seq)
PY
```

Expected: `before expiry [1]`, `expiry 4401 authentication failed`, `caught up [1, 2]`, and `live [1, 2, 3] max_hint_seq 3`. The expiry arrives after the two-second TTL plus the five-second leeway, not at the raw `exp`. The `4401` is not a revocation; if you scrape `$EDGE_OPS/metrics` during the drill, `messaging_ws_revocation_closes_total` stays unchanged.

### 13.4 Drill 4 — slow-consumer eviction and a clean resync

This drill recreates a disposable edge with the integration test's small queue bounds, so the slow-consumer path is deterministic rather than dependent on the kernel's send buffer. It opens a stalled reader, publishes valid hints, watches `4409` or a transport drop, then replaces the socket with a fresh `RoomSyncer` that reconstructs canonical history.

Start a disposable edge against the same database and Redis. The `-p 127.0.0.1:0:...` flags allocate ephemeral host ports, exactly as the integration harness does ([integration.py:2888-2924](../../tests/integration.py#L2888-L2924)):

```bash
EDGE_NAME="drill-edge-$(openssl rand -hex 4)"
dc run -d --no-deps --name "$EDGE_NAME" \
  -e WS_MAX_QUEUE_HINTS=2 -e WS_MAX_QUEUE_BYTES=512 -e WS_WRITE_TIMEOUT=400ms \
  -p 127.0.0.1:0:8092 -p 127.0.0.1:0:8093 edge
DRILL_EWPORT="$(docker port "$EDGE_NAME" 8092/tcp | awk -F: '{print $NF}')"
DRILL_EOPORT="$(docker port "$EDGE_NAME" 8093/tcp | awk -F: '{print $NF}')"
export DRILL_EDGE_WS="ws://127.0.0.1:$DRILL_EWPORT/v1/ws"
export DRILL_EDGE_OPS="http://127.0.0.1:$DRILL_EOPORT"
for _ in $(seq 1 60); do
  curl -fsS "$DRILL_EDGE_OPS/readyz" >/dev/null 2>&1 && break
  sleep .5
done
curl -fsS "$DRILL_EDGE_OPS/readyz" && echo
```

Now run the probe. It publishes valid hints with unique `event_id` values faster than the stalled reader can drain them, then resyncs the five canonical messages from HTTP history:

```bash
python3 - <<'PY'
import json, os, subprocess, sys, time, uuid
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import (LiveSubscription, RoomSyncer, WebSocketClosed,
                       WebSocketError)

project = os.environ["PROJECT"]
edge_ws = os.environ["DRILL_EDGE_WS"]
ops = os.environ["DRILL_EDGE_OPS"]
admin = client("service", "drill-slow-admin", "provision")
writer = client("human", "drill-slow-writer", "join send history")
reader = client("human", "drill-slow-reader", "join history")
room = admin.provision("group", [
    {"kind": "human", "sub": "drill-slow-reader"},
    {"kind": "human", "sub": "drill-slow-writer"},
], visibility="private", admission="managed")
messages = [writer.send(room, f"slow-{n}", f"slow body {n}") for n in range(1, 6)]
channel = f"messaging:v1:app:demo:conv:{room.lower()}"
password = next(line.split("=", 1)[1] for line in
                open(".local/dev.env", encoding="utf-8").read().splitlines()
                if line.startswith("REDIS_TEST_PASSWORD="))

def metric(name):
    from urllib.request import urlopen
    body = urlopen(ops + "/metrics", timeout=5).read().decode()
    for line in body.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    return 0.0

def quote(value):
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'

def publish(payloads):
    stdin = "".join(
        f"PUBLISH {quote(channel)} {quote(payload)}\n" for payload in payloads)
    env = {**os.environ, "REDISCLI_AUTH": password}
    result = subprocess.run(
        ["docker", "compose", "--env-file", ".local/dev.env", "-p", project,
         "exec", "-T", "-e", "REDISCLI_AUTH", "redis",
         "redis-cli", "--user", "testsub", "--raw"],
        env=env, input=stdin, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr

def hint(seq):
    return json.dumps({
        "schema_version": 1, "event_id": str(uuid.uuid4()),
        "event_type": "message.created.v1", "app": "demo",
        "conversation_id": room.lower(), "seq": seq,
        "created_at": "2026-12-05T00:00:00.000000Z",
    }, separators=(",", ":"))

stalled = LiveSubscription.open(edge_ws, reader.token(), room,
                                rcvbuf=4096, timeout=10)
try:
    published = 0
    while published < 400:
        publish([hint((published + offset) % 5 + 1) for offset in range(25)])
        published += 25
        time.sleep(0.05)
        if metric("messaging_ws_slow_consumer_closes_total") >= 1:
            break
    print("published", published,
          "slow_closes", metric("messaging_ws_slow_consumer_closes_total"))
    code = None
    try:
        while True:
            stalled.ws.recv_text(timeout=10)
    except WebSocketClosed as error:
        code = error.code
    except (WebSocketError, TimeoutError):
        code = None
    print("stalled close", code)
finally:
    stalled.close()

syncer = RoomSyncer(reader, edge_ws, room, cursor=0, timeout=10)
with syncer:
    syncer.wait_for_seq(5, timeout=20)
    print("resynced", [m["seq"] for m in syncer.messages])
    assert syncer.messages == messages
PY
```

Expected: a positive `slow_closes` count, `stalled close 4409` or `None` for a transport drop, and `resynced [1, 2, 3, 4, 5]`. The edge never silently drops a hint; it discards the queue and forces the client to resync. The fresh syncer's HTTP history is the recovery path. Remove the disposable edge when the drill is finished:

```bash
docker rm -f "$EDGE_NAME"
```

The integration test uses the same bounds and the same `SO_RCVBUF=4096` stall ([integration.py:3662-3670](../../tests/integration.py#L3662-L3670), [integration.py:3709-3741](../../tests/integration.py#L3709-L3741)). The default edge uses `256` hints, `65536` bytes, and `10s`; the small bounds make the eviction observable without publishing thousands of frames.

### 13.5 Drill 5 — stop Redis: API stays ready, edge goes unready

This is the process-boundary drill. Redis stops, the edge's live subscription closes `4503` or drops, the edge's canary fails `/readyz`, and the API still commits and serves history from PostgreSQL.

```bash
python3 - <<'PY'
import json, os, subprocess, sys, time
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import LiveSubscription, RoomSyncer, WebSocketClosed, WebSocketError

project = os.environ["PROJECT"]
base = os.environ["BASE"]
edge_ws = os.environ["EDGE_WS"]
ops = os.environ["EDGE_OPS"]
admin = client("service", "drill-outage-admin", "provision")
sender = client("human", "drill-outage-sender", "join send history")
reader = client("human", "drill-outage-reader", "join history")
room = admin.provision("group", [
    {"kind": "human", "sub": "drill-outage-sender"},
    {"kind": "human", "sub": "drill-outage-reader"},
], visibility="private", admission="managed")

def compose(*args):
    return subprocess.run(
        ["docker", "compose", "--env-file", ".local/dev.env", "-p", project, *args],
        capture_output=True, text=True, timeout=60)

def status(url):
    from urllib.request import urlopen
    from urllib.error import HTTPError
    try:
        with urlopen(url, timeout=3) as response:
            return response.status
    except HTTPError as error:
        return error.code

def wait_for(label, predicate, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            print(label, "ok")
            return
        time.sleep(0.5)
    raise RuntimeError(label + " timed out")

subscription = LiveSubscription.open(edge_ws, reader.token(), room, timeout=10)
try:
    compose("stop", "redis")
    try:
        subscription.ws.recv_text(timeout=15)
        print("socket: unexpected frame")
    except WebSocketClosed as error:
        print("socket close", error.code, error.reason)
    except WebSocketError as error:
        print("socket drop", error)

    wait_for("edge unready", lambda: status(ops + "/readyz") == 503)
    print("edge healthz", status(ops + "/healthz"))
    print("api readyz", status(base + "/readyz"))
    sent = sender.send(room, "outage-1", "committed while redis is down")
    print("sent seq", sent["seq"])
    print("history", [m["seq"] for m in reader.history(room)])
finally:
    subscription.close()
    compose("start", "redis")
    wait_for("edge ready", lambda: status(ops + "/readyz") == 200)

syncer = RoomSyncer(reader, edge_ws, room, cursor=0, timeout=10)
with syncer:
    syncer.wait_for_seq(1, timeout=20)
    live = sender.send(room, "outage-2", "after recovery")
    syncer.wait_for_seq(2, timeout=15)
    print("recovered", [m["seq"] for m in syncer.messages])
PY
```

Expected: `socket close 4503 unavailable` or `socket drop`, `edge unready ok`, `edge healthz 200`, `api readyz 200`, `sent seq 1`, `history [1]`, `edge ready ok`, and `recovered [1, 2]`. The API's readiness check is schema compatibility, not Redis. The edge's readiness check is schema plus the authenticated canary. That is the F2.1 boundary re-proven in F2.2.

### 13.6 Drill 6 — graceful `1012` drain and a privacy check

This drill stops the edge with the Compose grace and checks the close code, the exit status, the drain log, and the metric/log privacy.

```bash
python3 - <<'PY'
import os, subprocess, sys, time
sys.path.insert(0, "scripts")
sys.path.insert(0, "sdk/python")
from smoke import client
from messaging import LiveSubscription, WebSocketClosed

project = os.environ["PROJECT"]
edge_ws = os.environ["EDGE_WS"]
ops = os.environ["EDGE_OPS"]
admin = client("service", "drill-drain-admin", "provision")
reader = client("human", "drill-drain-reader", "join history")
room = admin.provision("group", [
    {"kind": "human", "sub": "drill-drain-reader"},
], visibility="private", admission="managed")
subscription = LiveSubscription.open(edge_ws, reader.token(), room, timeout=10)

def compose(*args):
    return subprocess.run(
        ["docker", "compose", "--env-file", ".local/dev.env", "-p", project, *args],
        capture_output=True, text=True, timeout=60)

from urllib.request import urlopen
metrics = urlopen(ops + "/metrics", timeout=5).read().decode()
print("metric families", sum(1 for line in metrics.splitlines()
                              if line.startswith("messaging_ws_") and " " in line))
print("labelled lines", sum(1 for line in metrics.splitlines()
                             if line.startswith("messaging_ws_") and "{" in line))

container = compose("ps", "-q", "edge").stdout.strip()
try:
    stop = subprocess.run(["docker", "stop", "-t", "15", container],
                          capture_output=True, text=True, timeout=30)
    print("stop exit", stop.returncode, stop.stderr.strip())
    try:
        subscription.ws.recv_text(timeout=15)
        print("drain: unexpected frame")
    except WebSocketClosed as error:
        print("drain close", error.code, error.reason)
finally:
    subscription.close()

exit_code = subprocess.check_output(
    ["docker", "inspect", "--format", "{{.State.ExitCode}}", container],
    text=True, timeout=10).strip()
logs = subprocess.check_output(
    ["docker", "logs", container], stderr=subprocess.STDOUT,
    text=True, timeout=10)
print("container exit", exit_code)
print("edge_drain", "edge_drain" in logs)
for label, value in (("room", room), ("room_lower", room.lower()),
                     ("reader_token", reader.token())):
    print(label, logs.count(value))
PY
```

Expected: `metric families 9`, `labelled lines 0`, `stop exit 0`, `drain close 1012 service restart`, `container exit 0`, `edge_drain True`, and zero occurrences of the room, its lowercase form, and the reader token in the logs. The drain records one structured `edge_drain` line with `outcome` and `duration_ms`, not the identifiers.

### 13.7 Cleanup

```bash
make down
# make reset
```

`make down` stops the stack and keeps the branch-scoped volume. `make reset` also removes the volume, which is the right choice after a destructive experiment. Do not run `make reset` if you need the local history for a later drill.

## 14. Supervisor walkthrough Q&A

These are the questions a careful reviewer is most likely to ask during the F2.2 walkthrough. Answer in the order: invariant, mechanism, evidence, disproof.

### Q1. Why not put the token in the WebSocket URL? It is simple and works with the browser API.

**Model answer.** Because a URL is a log line, a history entry, a cache key, and a `Referer`. A bearer token in `?token=` is exposed to every proxy and every screenshot. The browser WebSocket API cannot set an `Authorization` header, so the alternative is a cookie, which is ambient and enables CSWSH. F2.2 puts the credential in exactly one first text frame over TLS, rejects any query component including a bare `?`, rejects `Authorization` and `Sec-WebSocket-Protocol`, checks `Origin` exactly, and ignores `Cookie` ([server.go:110-145](../../internal/edge/server.go#L110-L145), [session.go:259-293](../../internal/edge/session.go#L259-L293)). The integration test sends `?token=secret`, a bare `?`, an `Authorization` header, and a subprotocol header and gets `400` before any upgrade ([integration.py:3266-3279](../../tests/integration.py#L3266-L3279)).

**Disproof.** Put a token in the query and inspect the ingress log or the browser history; the token is there. Add a cookie-based authorization path and open the socket from a page on an unlisted origin with a victim cookie; without the `Origin` rule, the socket succeeds.

### Q2. Why two membership checks instead of one?

**Model answer.** One check cannot close both races. Check #1 before `SUBSCRIBE` prevents an unauthorized socket from opening a Redis subscription; without it, a probe forces a broker dial. Check #2 after `SUBSCRIBE` and before `ready` catches a removal that committed before its `READ COMMITTED` snapshot. The subscription sits between them so no hint published after the ACK is missed. The code is [session.go:199-237](../../internal/edge/session.go#L199-L237); the unit test asserts zero subscriptions before check #1 and exactly one subscription for the "removed during subscribe" case, which then closes `4403` ([edge_test.go:482-540](../../internal/edge/edge_test.go#L482-L540)).

**Disproof.** Make `Subscribe` run before the first `IsMember`; a non-member now dials Redis. Remove the second check; a member removed during the subscribe receives `ready` and the next hint. The integration test's uniform `4403` matrix would still pass without check #2 for static non-members, which is why the unit test's "removed during subscribe" case matters.

### Q3. A member is removed after the second check but before `ready`. Is the socket authorized?

**Model answer.** It may receive `ready`, and the very next outbound hint check or idle sweep closes `4403` without delivering a hint after the check. The guarantee is a bound, not a linearization: `min(next dispatch, 15s)` plus any already-authorized in-flight write and the revalidation timeout. The decision states the residual window explicitly ([live-transport.md:43-47](../decisions/live-transport.md#L43-L47)). The integration test's dispatch and idle-sweep cases prove the two closure paths ([integration.py:3404-3462](../../tests/integration.py#L3404-L3462)).

**Disproof.** Remove a member in the window after the second check and before `ready`, then send a message. If the hint is written after the removal without a per-dispatch check, the boundary is broken. If the socket stays open forever with no traffic, the idle sweep is broken.

### Q4. Why check membership on every hint? That is a database query per message. Why not cache it?

**Model answer.** Because a cache needs invalidation, and an invalidation channel is the control plane F2.2 is avoiding. A Redis control publish would put membership events into the write path, which must stay Redis-free; a PostgreSQL `LISTEN/NOTIFY` bridge is deferred. The per-dispatch query is one lock-free `SELECT EXISTS` ([membership.go:5-17](../../internal/storage/membership.go#L5-L17)); its cost is an F3 measurement, not an assumption. The idle sweep bounds the no-traffic case at 15 seconds, anchored to `lastCheckStartedAt` so a slow write cannot stretch it ([session.go:602-615](../../internal/edge/session.go#L602-L615), [edge_test.go:782-806](../../internal/edge/edge_test.go#L782-L806)).

**Disproof.** Cache membership with a one-minute TTL and remove a member; the socket keeps receiving hints for up to a minute. Schedule the sweep from the write's return and block a write for 9.9 seconds; the revocation window stretches to 24.9 seconds.

### Q5. Why is `4401` different from `4403`, and why does only one increment the revocation counter?

**Model answer.** `4401` means the credential is unusable: empty, malformed, invalid, wrong-app, or effectively expired. The client must renew. `4403` means the credential is valid but the caller is not allowed: missing `history`, non-member, missing room, or cross-app room. The client must stop. Expiry is not a membership revocation, so it must not inflate `messaging_ws_revocation_closes_total`; otherwise an operator cannot distinguish a token-refresh problem from an authorization problem. The code returns `authFailed` on expiry ([session.go:550-552](../../internal/edge/session.go#L550-L552)) and `notAuthorized` on a false membership result, incrementing the counter only there ([session.go:582-585](../../internal/edge/session.go#L582-L585)). The integration test asserts `4401` with zero revocation closes for the two-second token ([integration.py:3518-3535](../../tests/integration.py#L3518-L3535)).

**Disproof.** Count revocations on expiry; the metric rises during a routine token refresh. Return `4403` for an expired token; a client that treats `4403` as terminal will not renew and will stay offline.

### Q6. A client stops reading. What exactly happens, and why not drop the oldest hint?

**Model answer.** The Redis reader enqueues frames until `q.length + q.inFlightHints >= 256` or the byte budget would exceed `65536`; the in-flight frame counts. On overflow it clears the queue, sets `slowConsumer`, records the close once, cancels the session, closes the subscription, and the writer sends `4409 ("slow consumer; resync history")` where writable. A hint write that times out is a transport-level close, also counted once. Dropping the oldest hint would leave the client unable to distinguish a quiet room from loss, so the edge never does it. The unit test `TestInFlightHintCountsAgainstQueueBounds` proves the in-flight accounting ([edge_test.go:1379-1423](../../internal/edge/edge_test.go#L1379-L1423)); the integration test stalls a `SO_RCVBUF=4096` reader and recovers all five messages with a fresh syncer ([integration.py:3709-3741](../../tests/integration.py#L3709-L3741)).

**Disproof.** Remove the in-flight counts; a queue of 256 plus one in-flight frame holds 257. Remove the 4409 path and drop the oldest hint; the client's cursor stops at a gap with no signal, and the next history page may look contiguous only by accident.

### Q7. Why a subscribed-mode `PING` instead of a normal `PING`?

**Model answer.** In RESP2 subscribed mode the connection is not in the normal request/response state; `PING <nonce>` is answered by `["pong", <nonce>]`, not `+PONG`. A normal `PING` parser would reject the array or misread it. The nonce proves the reply belongs to this keepalive, not to an earlier command. The keepalive timer runs independently of hint traffic, and `Receive` checks the pong deadline even while messages are arriving continuously, so a busy room cannot starve the liveness check ([pubsub.go:222-284](../../internal/broker/pubsub.go#L222-L284)). A missing pong closes `4503`, and the client reconnects and catches up.

**Disproof.** Use a normal `+PONG` parser in subscribed mode; the first keepalive fails against a healthy Redis. Send no keepalive; stop the Redis application path but keep TCP open; the edge never notices and the socket stays open with no hints.

### Q8. Why does `/readyz` use a nil-UUID canary instead of just `PING`?

**Model answer.** `PING` proves authentication and a live connection; it does not prove the ACL can `SUBSCRIBE` to the app's channel or `UNSUBSCRIBE` from it. The canary channel `messaging:v1:app:<app>:conv:00000000-0000-0000-0000-000000000000` matches the ACL pattern and never collides with a generated room. `CheckSubscribe` requires the exact subscribe and unsubscribe acknowledgements and skips at most eight messages that were published during the check ([pubsub.go:286-320](../../internal/broker/pubsub.go#L286-L320)). The integration test starts an edge with the `worker` credentials, which can `PING` and `PUBLISH` but not `SUBSCRIBE`; `/healthz` is `200` and `/readyz` is `503` because the canary gets `NOPERM` ([integration.py:3773-3780](../../tests/integration.py#L3773-L3780)).

**Disproof.** Use only `PING` for readiness and give the edge a user without `SUBSCRIBE`; `/readyz` stays green while every admission fails. Use a real room UUID as the canary; the check can interfere with a live subscription or fail on a deleted room.

### Q9. Why does the client need `RoomSyncer` at all? The socket delivers every hint.

**Model answer.** Pub/Sub is fire-and-forget. A client that is disconnected when a hint is published misses it permanently; a slow client is closed `4409`; a drain sends `1012`; a token expires `4401`. The only durable recovery is HTTP history. `RoomSyncer` persists the highest contiguous `seq`, subscribes and waits for `ready`, buffers hints, pages history while `len(page) == limit` or `max_hint_seq > cursor`, applies only `seq == cursor + 1`, and stops when the page is short and no hint is ahead ([messaging.py:920-960](../../sdk/python/messaging.py#L920-L960)). The off-by-one `hint.seq > cursor` is what prevents a hint that lands during an empty page from being stranded ([live-transport.md:55](../decisions/live-transport.md#L55)).

**Disproof.** Disconnect a client, publish a hint, reconnect without fetching history; the message is missing. Change the trigger to `hint.seq > cursor + 1` and publish `seq=11` while `after=10` returns `[]`; `seq=11` is stranded until an unrelated later hint. Start a syncer and apply a page out of order; the cursor advances over a gap.

### Q10. What exactly is verified, and what is still deferred?

**Model answer.** F2.2 is verified locally at `b506005`, with the keepalive hardening at `23619e1`: authenticated first-frame admission, two-sided membership checks, metadata-only Hint v1 fanout, per-dispatch and idle-sweep revocation, `4401` expiry, `4403` denial, `4408` framing, `4409` backpressure, `4429` caps, `4503` dependency failure, read-only Redis ACL, API independence, graceful `1012` drain, real-Redis subscriber keepalive and client heartbeat, and the pure-stdlib `RoomSyncer` catch-up invariants, on real PostgreSQL 15.16 and real Redis 8.6.1 in the disposable Compose lab. The evidence is [F2.2.md:7-38](../engineering/evidence/F2.2.md#L7-L38). Not claimed: multi-replica or production scale, TLS termination inside `messaging edge`, F3 open-loop latency/throughput, F4 subscription aggregation, F5 fault matrices, F7 Core integration, F8 durable acknowledged consumers, multi-room multiplexing on one socket, membership incarnation or change feeds, retention, or exactly-once delivery. F2.2 is owner accepted on 5 December 2026, merged to local main at `0c43aec`, and tagged `f2.2-verified` at the final evidence/handoff baseline.

**Disproof.** Point at a claim of exactly-once socket delivery, multi-replica failover, or production TLS inside the edge and check the code; none exists. Point at `main` for an F2.2 merge or at the tag list for `f2.2-verified`; neither exists. Point at the evidence for a benchmark; F2.2 has none, and F3 owns it.

## 15. What this chapter does not claim

This is a teaching chapter for F2.2, not a claim that the messaging engine is finished. The following are deliberately outside this scope:

- **Exactly-once socket delivery.** The hint is at-least-once, and the socket is ephemeral. A disconnect, overflow, expiry, or drain loses live hints; the client recovers through history.
- **Message bodies on the socket.** The edge is read-only and metadata-only. Bodies and canonical order are PostgreSQL `messages(seq)` through authorized HTTP history.
- **A membership change feed or incarnation.** The edge sees current membership; a leave and rejoin that both commit between two checks are unobserved. Schema v4 has no membership version.
- **Multi-room multiplexing on one socket.** One socket is one `(app, conversation)` subscription. Multiple devices and multiple sockets are allowed, but each is independent.
- **A production TLS termination inside `messaging edge`.** TLS is expected at the trusted ingress. The Compose lab is loopback with `sslmode=disable` for PostgreSQL and `redis://` for Redis.
- **Multi-replica behavior, broker failover, or production scale.** The verified lab is one PostgreSQL instance, one Redis instance, one API, one worker, and one edge. F3–F5 own load, fanout, and fault matrices.
- **Subscription aggregation or local fanout.** Each authorized socket opens its own Redis subscription. F4 owns aggregation.
- **Durable acknowledged consumers.** The edge does not acknowledge, persist, or replay hints. F8 owns durable consumers.
- **Retention or history trimming.** History and published outbox rows are retained indefinitely for now. The owner's retention decision is recorded at [live-transport.md:94](../decisions/live-transport.md#L94).
- **Core integration or AI memory.** F7/F8 remain separately authorized.
- **A claim that the edge is the only possible transport.** It is the F2.2 implementation of the contract, not the only design that could satisfy it.

## 16. Evidence and acceptance

The implementation revision for this chapter is `b506005` (`b506005db25135955224db09e5e83abc0c500b3b`, branch `f2.2/live-transport`); test and documentation hardening is `23619e1` (`23619e1dba6eaf3277fda06e67e4cd95357d8f0a`). Raw verification excerpts (`check-b506005.txt`, `integration-b506005.txt`) were recorded unchanged at `6cd5db6` (`6cd5db6fafddc71f17f7c05bcc3beda2e621747e`), with hardened-gate excerpts `check-23619e1.txt`/`integration-23619e1.txt`, and a prose typo in `F2.2.md` (`8/4`→`12/4` edge pool default) was corrected at `6c520e9`. The verification record is [F2.2.md:7-38](../engineering/evidence/F2.2.md#L7-L38):

- `make check` plus a 10× race stress: exit `0`; **157 top-level Go tests across all 9 packages** under `-race` (`cmd/devissuer` 4, `cmd/messaging` 23, `internal/broker` 17, `internal/edge` 28, `internal/httpapi` 24, `internal/identity` 6, `internal/outbox` 16, `internal/storage` 31, `migrations` 8), with `go test -race -count=10 ./internal/broker ./internal/edge` passing in `11.580s` and `49.186s`, and **63/63 Python SDK unit tests** in `7.588s`. The `make verify` internal check re-ran the SDK suite in `7.792s`. [Top-level summary](../engineering/evidence/check-b506005.txt).
- `make verify`: exit `0`; disposable Compose stack; **3/3 smoke PASS lines** (`PASS agent send and human history`, `PASS outbox worker publish`, `PASS edge live hint and history sync`), **63/63 SDK unit tests** in `7.506s`, and **66/66 integration tests** (59 F0/F1.1/F1.2/F2.1 baseline + 7 new `LiveEdgeIntegrationTest`) in `283.766s`, followed by clean teardown and zero leaked triggers, functions, policies, containers, or scratch databases. [Runner output excerpt](../engineering/evidence/integration-b506005.txt).
- Hardened gate at `23619e1`: `make check` exit `0` (157 Go tests under `-race`, 63/63 SDK tests in `8.370s`) and `make verify` exit `0` with **67/67 integration tests** in `434.327s`, including `test_edge_broker_and_client_keepalive` against real Redis subscribed-mode `PING`/`pong` and the edge client heartbeat. [Runner output excerpt](../engineering/evidence/integration-23619e1.txt).
- Final merge gate at `0c43aec`: `make check` exit `0` (157 Go tests under `-race`, 63/63 SDK tests in `8.502s`) and `make verify` exit `0` with **67/67 integration tests** in `246.152s`, including the keepalive test; clean teardown. [Runner output excerpt](../engineering/evidence/integration-0c43aec.txt).
- **Schema:** unchanged at `v4`; zero new migrations in F2.2; `MinSupportedVersion = 4`, `MaxSupportedVersion = 4`; all four migration checksums byte-for-byte unchanged ([F2.2.md:11-17](../engineering/evidence/F2.2.md#L11-L17)).
- **Dependencies:** 3 direct, 0 indirect — `github.com/golang-jwt/jwt/v5 v5.3.0`, `github.com/gorilla/websocket v1.5.3`, `github.com/lib/pq v1.10.9`. Gorilla is pinned for RFC 6455 framing with compression disabled; the Python SDK remains pure stdlib ([go.mod:5-9](../../go.mod#L5-L9), [F2.2.md:17](../engineering/evidence/F2.2.md#L17)).
- **Nine label-free metrics** ([server.go:383-397](../../internal/edge/server.go#L383-L397), [integration.py:91-97](../../tests/integration.py#L91-L97)). The semantics are:

| Type | Exact name | Meaning |
| --- | --- | --- |
| Gauge | `messaging_ws_connections_active` | Ready sessions; pending admissions are excluded. |
| Counter | `messaging_ws_admissions_total` | Successful `ready` writes. |
| Counter | `messaging_ws_admission_failures_total` | Every pre-`ready` failure, including capacity rejects. |
| Counter | `messaging_ws_hints_sent_total` | Successful hint writes. |
| Counter | `messaging_ws_slow_consumer_closes_total` | Overflow or write-timeout closes, counted once per socket. |
| Counter | `messaging_ws_revocation_closes_total` | Post-`ready` membership denials; expiry is excluded. |
| Counter | `messaging_ws_revalidations_total` | Post-`ready` membership database attempts. |
| Counter | `messaging_ws_subscribe_errors_total` | Subscription setup failures, unexpected stream loss and malformed broker hints. |
| Gauge | `messaging_ws_drain_seconds` | Elapsed time of the last completed drain. |

Every family is label-free; no app, room, event, subject, channel, token or error string is a label.

- **Ports:** API `8090 -> 18094`, worker `8091 -> 18095`, edge WS `8092 -> 18096`, edge ops `8093 -> 18097` ([compose.yaml:77-78](../../compose.yaml#L77-L78), [compose.yaml:91-92](../../compose.yaml#L91-L92), [compose.yaml:112-114](../../compose.yaml#L112-L114)).
- **Redis ACL:** `edge` and `testedge` are `-@all +ping +subscribe +unsubscribe` with `resetchannels`; `worker` is `+ping +publish`; `default off` ([compose.yaml:50-54](../../compose.yaml#L50-L54)).
- **Config defaults:** `1000` connections, `128` pending, `5s` admission, `15s` revalidation, `2s` revalidation timeout, `2s` subscribe timeout, `256` hints, `65536` bytes, `10s` write, `30s` ping, `10s` pong, `10s` drain, `1s` ready; broker keepalive `15s`/`5s` ([config.go:38-55](../../internal/edge/config.go#L38-L55), [main.go:305-320](../../cmd/messaging/main.go#L305-L320)).

- **Cross-family review provenance and the full test inventory** are summarized in [F2.2.md:19-34](../engineering/evidence/F2.2.md#L19-L34).

Two operational blast radii deserve explicit mention. A malformed Hint, or a valid Hint for another app or room published on a conversation channel, makes every subscriber of that conversation fail closed with `4503` and resync through history; the publisher ACL is the trust boundary. Separately, 128 unauthenticated upgraded sockets can hold the pending-admission cap for the five-second admission window, after which new connections receive `4429` and then `503`. Ingress rate limiting is assumed but not implemented by the edge.

**Acceptance status.** F2.2 is `VERIFIED` locally at `b506005`, with keepalive hardening at `23619e1`, within the stated scope: authenticated WebSocket admission, pre-`ready` double membership checks, Hint v1 metadata-only fanout, bounded backpressure (`4409`), connection caps (`4429`), live credential expiry (`4401`), per-dispatch and idle-sweep revocation (`4403`), read-only Redis ACL isolation, API independence during a Redis outage, bounded graceful drain (`1012`), real-Redis subscriber keepalive and client heartbeat, and the pure-stdlib Python `RoomSyncer` catch-up invariants. Owner acceptance was recorded on 5 December 2026; this chapter is teaching material, not a substitute for the owner's review. F2.2 is merged to local main at `0c43aec` and tagged `f2.2-verified` at the final evidence/handoff baseline. F3–F5 benchmarks, fanout, and fault matrices; F7 Core integration; and F8 durable acknowledged consumers remain out of scope. No part of this chapter claims exactly-once delivery, hint durability, cross-worker ordering, multi-room socket multiplexing, a membership incarnation, production TLS inside the edge, or production scale.
