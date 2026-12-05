# F3.1 parity table: what is actually compared

Status: **FROZEN for the F3.1 manifest; implemented and measured; see the
[F3.1 evidence](../../engineering/evidence/F3.1.md).** This table is required by
the [F3.1 brief](../../handoff/F2.2.md#next-milestone-brief-f31--open-loop-load-generator-parity-instrumentation-and-baseline-performance-study)
and the [experimental protocol](../protocol.md). It identifies every extra
fetch, retry, authorization check and history page between the HTTP reference
path and the A2 live-hint path. The hint frame and the sender ACK are not
delivery end points.

## Primary end point

A message is complete for one recipient when all of the following are true:

1. the recipient's reader has a reason to look (a live hint, or a scheduled
   catch-up fetch);
2. the reader has fetched canonical history over
   `GET /v1/conversations/{id}/messages?after=<cursor>`;
3. the reader has applied the message with `seq == cursor + 1`, advancing its
   cursor contiguously.

The completion timestamp is the reader's `CLOCK_MONOTONIC` application time.
The headline interval is **scheduled send -> body applied**. A second interval,
**actual send start -> body applied**, is reported separately so generator lag
cannot be mistaken for service latency. A hint is a wake-up signal, never a
body, acknowledgement or delivery guarantee. A sender ACK proves durable commit,
not recipient availability.

## Operation-by-operation parity

| # | Operation | HTTP-only reference | A2 live-hint path | Extra in A2 | Inside send->body? | Clock domain |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Sender credential verification (JWT, `send` scope) | yes | yes | no | yes, inside send | client / server |
| 2 | Send transaction: conversation lock, membership, idempotency, `seq`, message + outbox commit | yes | yes | no | yes, inside send | PostgreSQL |
| 3 | Sender HTTP ACK fully read | yes | yes | no | recorded, not the end point | client monotonic |
| 4 | Worker claim of one outbox row | no | yes | yes | indirectly: delays the hint | PostgreSQL |
| 5 | Worker `PUBLISH` of Hint v1 | no | yes | yes | indirectly | Redis |
| 6 | Worker marks the row published | no | yes | yes | indirectly | PostgreSQL |
| 7 | Redis fanout to one subscription per authorized socket | no | yes | yes | indirectly | Redis / edge |
| 8 | Edge credential verification (JWT, `history` scope) | no | yes | yes, per socket | indirectly | edge |
| 9 | Edge membership check #1 before `SUBSCRIBE` | no | yes | yes, per admission | indirectly | PostgreSQL |
| 10 | Edge `SUBSCRIBE` plus membership check #2 before `ready` | no | yes | yes, per admission | indirectly | Redis / PostgreSQL |
| 11 | Edge membership recheck immediately before every hint write | no | yes | **yes, per hint** | indirectly: delays the hint | PostgreSQL |
| 12 | Edge hint frame write | no | yes | yes | indirectly | edge / client |
| 13 | Reader receives the hint | no | yes | yes | recorded diagnostic | client monotonic |
| 14 | Reader history fetch: JWT `history`, SQL membership + message page | yes | yes | no | **yes: fetch interval** | client monotonic / PostgreSQL |
| 15 | Reader applies contiguous `seq` and advances the cursor | yes | yes | no | **yes: completion time** | client monotonic |
| 16 | Extra fetch: hint before ACK, fetch misses the just-committed message, gap, or multi-page catch-up | no | possible | **yes, recorded** | yes: completion is the first fetch that yields the body; every attempt is counted | client monotonic |
| 17 | Reconnect / resync after a socket loss | no | possible | yes, recorded | excluded from the fault-free baseline; if it occurs, the run is flagged | client monotonic |
| 18 | Sender ACK reconciliation when `ACK.seq > cursor + 1` | no | possible | yes, recorded | yes, because it can force an extra fetch | client monotonic |

## Authorization checks per completed body

| Check | HTTP-only reference | A2 live-hint path |
| --- | --- | --- |
| Sender JWT (`send`) | 1 per write | 1 per write |
| Sender membership in the send transaction | 1 per write | 1 per write |
| Edge JWT (`history`) | none | 1 per socket admission |
| Edge membership check #1 | none | 1 per socket admission |
| Edge membership check #2 | none | 1 per socket admission |
| Edge membership check before each hint | none | **1 per hint per socket** |
| Reader JWT (`history`) | 1 per fetch | 1 per fetch |
| Reader membership in the history SQL | 1 per fetch | 1 per fetch |

The per-dispatch edge check is the load-bearing A2 cost. It is inside the
send->body interval because it delays the hint, even though it is not a fetch.
The two admission checks are per socket, not per message, and are amortized over
the run.

## Extra fetches are counted, never hidden

The analysis records one `fetch` record per attempt and one `recipient` record
per expected `(message, recipient)`. It reports:

- `fetch_count` per completion and total fetch attempts;
- `missing_fetch`: a `200` fetch returned zero messages and a later attempt
  returned the body;
- `hint_before_ack`: `hint_ns < ack_ns`, including a completion that happens
  before the sender's ACK;
- `pages`: history pages in an attempt, so a multi-page catch-up is visible;
- `reconnects`: a socket loss or explicit reconnect event;
- `missing`, `duplicate`, `extra` and `error` counts against the manifest's
  expected recipient set.

Rules that keep the counts honest:

- A hint with `seq <= cursor` causes no fetch; it is already applied.
- A hint with `seq > cursor` triggers a fetch, even if the previous fetch
  returned an empty page.
- A hint with `seq > cursor + 1` buffers and fetches `after=cursor`; the reader
  never jumps over a gap.
- A sender ACK with `s <= cursor` is ignored; `s == cursor + 1` advances;
  `s > cursor + 1` buffers and fetches `after=cursor` first.
- A duplicate `event_id` is suppressed by the edge and again by the reader; it
  does not become a second completion.
- A missing completion at drain is a result, not a reason to rerun until green.

## Clock domains

| Domain | Source | Use |
| --- | --- | --- |
| Generator and readers | `CLOCK_MONOTONIC` nanoseconds on the one measured host | scheduled send, actual send, hint receive, fetch start/end, apply, ACK receive |
| PostgreSQL | `statement_timestamp()` / `clock_timestamp()` | server commit and row timing; never substituted for client latency |
| Redis | no timestamp in Hint v1 | transport ordering only |
| Message metadata | `created_at` in Hint v1 / HTTP `Message` | correlation and diagnostics; never the primary latency clock |

The generator and readers are separate processes on the same host. They record
absolute `CLOCK_MONOTONIC` nanoseconds, not serialized `time.Time` values (Go
drops the monotonic component when a `time.Time` is serialized) and not
`CLOCK_REALTIME`.

## Parity conclusion

Both paths end at the same complete-body end point: an authorized reader has
fetched the canonical body and applied it contiguously. A2 adds worker, Redis
and edge work and a per-dispatch membership query; those are inside the measured
interval because they delay the hint. The HTTP-only reference is a lower bound
on fetch-and-apply cost, not an equivalent delivery mechanism, so F3.1 uses
**A2 only** as the baseline cell. Hint latency is a diagnostic, not the
headline.
