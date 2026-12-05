# The hint is not the body

A sender gets `200`. The message is durably committed. A hint goes to Redis, an edge socket writes a seven-field frame, and the phone buzzes. It looks delivered.

Then the reader opens the conversation and the message is not there yet. The hint told the client to look; the body still has to be fetched over HTTP, authorized against current membership, and applied in sequence. In the F3.1 measurements, that last mile took much longer than the sender ACK: the complete-body median was 245 ms in the one-core 10/s cell and 187 ms in the two-core 20/s cell. A batch-trigger diagnostic initially suggested the worker poll and hint path carried most of the median, but an audit found that the reader stamped one hint onto every message in a multi-message fetch; that sub-interval is not a clean per-message decomposition. The end-to-end wait is the defensible number, and at a modest 20 sends/s with one database core the whole path fell over not because the socket was slow, but because the database was busy.

This is the story of a measurement that started with a simple rule: **a hint is not a body, and a sender ACK is not delivery.** It ended with a two-cell baseline, a preserved failure, and a resource finding that is more useful than a single “fast” number.

## What the `200` promises

A successful send means PostgreSQL committed the message, its sequence and its outbox row. It does not mean the worker published, the edge wrote, a reader received, or a reader applied. The F2.1 outbox is at-least-once and can publish out of order; the F2.2 edge can close a slow consumer; Redis is ephemeral. The only end point that proves a reader has the message is the canonical history fetch plus contiguous application:

```
scheduled send
  └─ HTTP POST + PostgreSQL commit ........ ACK
       └─ outbox claim + Redis publish
            └─ edge membership check + hint .... send → hint
                 └─ HTTP history fetch + apply .. hint → body
                      = complete body ............ send → body
```

Everything in the F3.1 analysis is built around that last line. A hint-only benchmark would have measured the doorbell and called it the letter.

## What we measured

Five independent repetitions per accepted cell, 20 Go readers plus 5 Python `RoomSyncer` parity readers, 256 B and 1024 B bodies, Poisson arrivals, 30 s warmup, 120 s measure, 10 s drain. The generator is open-loop; the readers record the hint time, fetch start/end, applied time and fetch count. A hand-computable fixture covers a hint that arrives before the sender ACK and a first history fetch that misses the just-committed message. The analysis deliberately deletes and duplicates records to prove it reports those failures instead of smoothing them.

| Cell | Readers | Rate | PG cores | p50 | p95 | p99 | DB/core mean | Measure skips |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A, constrained baseline | 20 + 5 parity | 10/s | 1 | 245 ms | 491 ms | 619 ms | 62.9% | 0 |
| B, resource sensitivity | 20 + 5 parity | 20/s | 2 | 187 ms | 384 ms | 474 ms | 50.1% | 0 |
| Preserved pilot | 20 + 5 parity | 20/s | 1 | 386 ms | 834 ms | 1.03 s | 90.6% | 220 |

All 118,600 measured bodies in Cell A and all 238,840 in Cell B completed; there were no missing, duplicated, extra or wrong-body records, and the Python parity subset agreed. The per-recipient p99 is powered at 23,200–48,660 completions per repetition. The per-message “all readers finished” p99 is exploratory: Cell A has 5,930 messages across five repetitions (1,160–1,209 each) and Cell B 11,942 (2,334–2,433 each), and repetitions are not pooled. The archived per-message bootstrap interval was invalid; the corrected intervals are in the F3.1 evidence.

## The first surprise: the batch trigger, not the individual hint

The common assumption is that the history fetch is the expensive part and the socket hint is nearly free. The raw diagnostic at first looked like the other way around:

| Cell | Send → hint p50 | Hint → body p50 | Hint → body p99 |
| --- | --- | --- | --- |
| A | ~195 ms | ~16 ms | ~231 ms |
| B | ~161 ms | ~9 ms | ~148 ms |

That table is a **batch-trigger diagnostic**, not a per-message decomposition. The worker polls every 250 ms, so hints arrive in waves; 95–96% of Cell A completions and 98.5–98.6% of Cell B completions fetched more than one message, and 70.4%/80.7% piggybacked on an earlier message's hint. The reader stamped the triggering hint's timestamp on every message in the batch, which even produced 3,512/4,704 negative `send→hint` values. The hint path still includes the worker claim, the Redis publish, the edge's per-dispatch membership check and the socket write; the history fetch is still a small read at the median and a tail under database contention. But the audit showed that the clean per-message split was an instrumentation artifact.

That does not make the hint the delivery. It makes the hint part of the path, and it says the measurement needed one more bug fix before the decomposition could be trusted. The complete-body interval did not have that defect.

## The second surprise: the database is the line

At 20 sends/s with one pinned PostgreSQL core, the database ran at **90.6% mean / 103.6% max**. The generator's in-flight cap filled, 220 measured offers were skipped, and the per-recipient p99 reached **1.03 s**. That run is not a service result: a saturated generator and database cannot answer “how fast is the service?” It is preserved as an invalid saturation observation.

Lowering to 10 sends/s on the same one-core topology made the database 62.9% mean, met every measured offer and produced a 619 ms p99. Giving PostgreSQL a second core at 20 sends/s made it 50.1% per core (49.4–52.0%), met every offer and produced a 474 ms p99.

The tempting fix was PostgreSQL connection tuning. The data says no: the accepted cells' buffer hit ratios were 99.91–99.96% (A) and 99.81–99.90% (B); the 99.985% figure belongs to the saturated one-core pilot. Temp bytes were zero, and the accepted cells' wait profile was dominated by client-idle time with only 0.5–4.2% non-idle samples and small tuple/transaction-id lock counts; the saturated pilot separately recorded 16.2% non-idle and 80.2% of active backends on tuple/transaction-id locks. Measure-window transaction rates were about 689–715/s in Cell A and 1,238–1,294/s in Cell B. More connection slots would add concurrency to a busy core, not remove the query/transaction cost. The lever was resource allocation and query rate: a second core gave the database scheduling headroom, and the lower rate reduced the query count.

The second core did not halve the work. The two-core cell used about 1.00 cores of total database CPU (0.99–1.04) — roughly the same work as the one-core 20/20 attempt — but spread over two cores, so concurrent backends could make progress instead of queueing. That is why the p99 fell even though the total CPU was similar.

## Why the two-core cell is not a clean causal proof

Cell B also changed the offered rate, the service placement and the generator in-flight cap (8 to 16). The one-core 20/20 pilot used in-flight 8. A future one-core 20/20 cell with in-flight 16 would separate the generator cap from the database saturation. Until then, Cell B is a **resource-sensitivity operating point**, not a single-variable estimate. The result supports the database explanation; it does not isolate every contribution.

This is the kind of honesty a measurement study needs. A benchmark that changes four things and reports one p99 is not wrong because it is fast; it is wrong because it cannot say what caused the difference.

## What a failed pilot is worth

The 20/20 one-core run is kept in the evidence archive with its 287 skipped offers. It is not deleted, not rerun until green, and not used as a baseline. The frozen headroom rule did its job: it stopped a saturated client from becoming a service claim. The one-core 20/10 cell also has a single warmup-only skip in repetition 501; the run-level flag and the measure-window flag are both recorded, and every measured window has zero skips. That distinction matters. Hiding the warmup skip would make the cell look cleaner than it was; treating it as a measured failure would throw away a valid window.

## What this means for the architecture

The F2.2 edge added three candidate costs: one Redis subscription per socket, one membership query per dispatch, and one HTTP history fetch per reader. At 20 readers plus 5 parity readers, the edge and Redis stayed cheap relative to PostgreSQL. The database membership checks and history reads were the first limit. That changes the F4 question: subscription aggregation may reduce broker subscriptions and hint copies, but it may not move the reader-visible p99 unless it also reduces database work. A membership cache or change feed, or batching the history read, is a different decision with its own consistency and revocation consequences. F4 should test whether aggregation reaches the reader, not only whether it lowers broker traffic.

The 50-reader cell, queue saturation, replica/issuer/broker faults and a Core or historical-B0 comparison remain open. The two accepted cells are a bounded A2 baseline, not a general throughput claim. They were measured on one Codespace with four logical CPUs (two physical cores × two SMT threads) over loopback with synthetic identities and bodies; the collector and parity clients were unpinned, and a different host may differ.

## The lesson

Measure the last mile, not the doorbell. A hint is a wake-up signal; the body is the authorization and the fetch. At this scale the database, not the socket, was the line, and the cheapest way to make the line move was to give it more breathing room and reduce the number of queries — not to buy more connection slots.

**The one-sentence version:** at 10 sends/s one PostgreSQL core delivered every measured body at p99 619 ms; at 20 sends/s the one-core cell saturated and is invalid, while two cores delivered every measured body at p99 474 ms. The batch-trigger diagnostic pointed at the worker/hint path, but the audit showed that a clean per-message split was not measured; the complete-body wait is the result.

---

Evidence: [F3.1 verification](../engineering/evidence/F3.1.md) · Cells: [A](../experiments/f3.1/cells/f3.1-baseline-cell/cell.md), [B](../experiments/f3.1/cells/f3.1-b2c-cell/cell.md) · Teaching: [Chapter 5](../learning/05-measuring-the-last-mile.md) · Report: [standalone-messaging.md](../reports/standalone-messaging.md).
