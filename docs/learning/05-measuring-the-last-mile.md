# Chapter 5: Measuring the Last Mile

**Complete-body availability, generator headroom and the database limit**

Status: **F3.1 MEASURED, VERIFIED, OWNER-AUTHORIZED FOR MERGE/TAG, AND MERGED
LOCALLY.** Measurement code `d5196c5` (one-core cells, pilots and smoke) and
`a6cae93` (two-core resource cell and per-core CPU accounting); evidence and
analysis freeze `ba58673`; full record in the [F3.1 evidence](../engineering/evidence/F3.1.md).
The owner authorized merge/tag on 6 December 2026. The merge is `c08ac4c`;
the annotated tag `f3.1-verified` points at `283ceac`; main and tag were pushed
to origin on 6 December 2026; teach-back remains separate and pending.

Earlier chapters ended at a mechanism: a durable message, an outbox row, a
metadata-only hint, an authenticated socket. This chapter asks the next
question, the one a reader actually cares about:

> When the sender is told the message is committed, how long until another
> authorized person has the **whole body** in front of them, and what is the
> first thing that stops it from being fast?

The short answer is uncomfortable and useful. A hint is not a body. At 20
readers, the database — not the socket, not Redis, not the worker — was the
first limit. The median wait sat in the hint path, while the HTTP history fetch
was cheap at the median and grew a tail under database contention. A 20/20
one-core run saturated the database and is preserved as invalid; giving
PostgreSQL a second core made the same 20/20 load stable and faster.

## The reader who had nothing

A sender gets `200`. The message is durably committed. A hint goes to Redis, an
edge socket writes seven metadata fields, and the phone buzzes. Then the reader
opens the conversation and sees nothing yet. The hint was a doorbell. The body
still has to be fetched from `GET /v1/conversations/{id}/messages?after=<cursor>`,
authorized against current membership, and applied in sequence.

A benchmark that stops at the doorbell will report a beautiful number and the
wrong quantity. F3.1 therefore froze one end point before collecting any timing:

> **scheduled send -> the authorized reader has fetched the canonical body over
> HTTP and applied it with `seq == cursor + 1`.**

The sender ACK, the hint frame and the worker's publish are recorded, but none
of them is delivery. The hint path and the HTTP fetch are both inside the same
client-side interval, joined by canonical message sequence.

## The boundary that makes the number meaningful

| Invariant | Why it exists |
| --- | --- |
| One complete-body end point | A hint-only metric overstates delivery; a sender ACK only proves commit. |
| One host `CLOCK_MONOTONIC` | Generator and readers are separate processes; wall-clock or serialized `time.Time` values cannot be joined. |
| One record per scheduled write | Includes skipped offers, failed sends, status and generator lag, not just successes. |
| One record per expected recipient | Missing, duplicate and extra records are results, not noise to smooth away. |
| A hand-computable fixture | Proves the analysis on a hint-before-ACK case and a first fetch that misses the just-committed message. |
| Deleted/duplicated-record tests | A measurement pipeline that cannot detect a deleted or duplicated record is not evidence. |
| Generator headroom | A p99 from a saturated generator is not a service result. |
| Preserve failures | No rerun-until-green; the invalid 20/20 one-core pilot stays in the record. |
| Per-core CPU accounting | A database container on two cores is not “saturated” at 90% total; it is saturated only when a pinned core is exhausted. |
| No pooled repetitions | Each repetition keeps its own p50/p95/p99; the cell reports variation, not a pooled pseudo-sample. |

The fixture is deliberately small enough to compute by hand. It contains one
message whose hint arrives before the sender ACK, and another where the first
history fetch returns an empty page and the second returns the body. The
expected p50/p95/p99 and the fetch counts are asserted exactly. The negative
tests delete a recipient record, duplicate it, add an extra recipient, delete a
fetch record, and corrupt a line; each must produce a named flag or an analysis
error. The analysis is not allowed to “fix” a missing record by guessing.

## The measurement pipeline

```mermaid
flowchart LR
    G["Go generator<br/>(open loop)"] -->|"POST /messages"| A["API"]
    A -->|"commit message + outbox"| P[("PostgreSQL")]
    P -->|"claim"| W["worker"]
    W -->|"PUBLISH Hint v1"| R["Redis"]
    R -->|"hint"| E["edge"]
    E -->|"member check + frame"| GR["Go readers"]
    E -->|"member check + frame"| PY["Python RoomSyncer parity"]
    GR -->|"GET messages?after=cursor"| A
    PY -->|"GET messages?after=cursor"| A
    A -->|"canonical body"| GR
    A -->|"canonical body"| PY
    C["metrics collector"] -.-> A
    C -.-> P
    C -.-> R
    C -.-> E
    G --> RAW["raw JSONL"]
    GR --> RAW
    PY --> RAW
    C --> RAW
    RAW --> AN["analyze.py"]
    AN --> CELL["aggregate_cell.py<br/>cell tables + figure"]
```

The generator and readers are separate processes pinned to different cores. The
collector reads the existing API/worker/edge metrics, Docker CPU/RSS/PIDs,
PostgreSQL wait/transaction counters, Redis `INFO`/`PUBSUB NUMSUB`, and host
load/steal. The Python `RoomSyncer` subset uses the reference SDK on five
dedicated room members; it is a parity check, never the headline.

## The timeline that explains the number

```mermaid
sequenceDiagram
    participant Gen as Generator
    participant API as HTTP API
    participant PG as PostgreSQL
    participant WK as Worker
    participant RD as Redis
    participant ED as Edge
    participant R as Reader
    Gen->>API: POST /messages (scheduled)
    API->>PG: commit message + outbox
    API-->>Gen: 200 ACK
    WK->>PG: claim outbox row
    WK->>RD: PUBLISH Hint v1
    RD->>ED: hint
    ED->>PG: IsMember (per dispatch)
    ED->>R: hint frame
    R->>API: GET messages?after=cursor
    API->>PG: history read
    API-->>R: canonical body page
    R->>R: apply seq == cursor + 1
    Note over Gen,R: send→hint (worker/Redis/edge) + hint→body (HTTP fetch/apply) = send→body
```

The two sub-intervals are recorded separately on the same monotonic clock. They
answer different questions and cannot be added across different clock domains.

## What the cells show

Five repetitions per accepted cell, 20 Go readers plus 5 Python parity readers,
256 B / 1024 B bodies, Poisson arrivals, 30 s warmup, 120 s measure, 10 s drain.

| Cell | Offered rate | PG cores | p50 | p95 | p99 | DB/core mean | Measure skips | Outcome |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A, constrained baseline | 10/s | 1 | 245 ms | 491 ms | 619 ms | 62.9% | 0 | accepted, 5/5 measure-valid |
| B, resource sensitivity | 20/s | 2 | 187 ms | 384 ms | 474 ms | 50.1% | 0 | accepted, 5/5 fully valid |
| Preserved pilot | 20/s | 1 | 386 ms | 834 ms | 1.03 s | 90.6% | 220 | **invalid**, 287 total skips |

All 118,600 measured recipient bodies in Cell A and all 238,840 in Cell B
completed; there were no missing, duplicate, extra or wrong-body records, and
the Python parity records agreed. Cell A has one warmup-only skipped offer in
repetition 501; every measured window has zero skips. The per-recipient p99 is
powered; the per-message “all readers finished” p99 is exploratory because each
repetition has only ~1.2k–2.4k messages. The cell figures are committed under
[Cell A](../experiments/f3.1/cells/f3.1-baseline-cell/cell.md) and
[Cell B](../experiments/f3.1/cells/f3.1-b2c-cell/cell.md).

Three findings carry into the report:

1. **The database is the first limit.** At 20/20 with one core it used 90.6% of
   that core; 220 measured offers were skipped and p99 reached 1.03 s. At 20/10
   one core it used 62.9% and p99 was 619 ms. At 20/20 with two cores it used
   48.7% per core and p99 was 474 ms.
2. **The hint is not the body.** Send→hint p50 was ~194 ms in Cell A and ~157 ms
   in Cell B; hint→body p50 was ~16 ms and ~9 ms. Under database contention the
   fetch tail grows: hint→body p99 ~231 ms in Cell A and ~142 ms in Cell B.
3. **Resource allocation, not connection tuning, is the lever.** The database
   buffer hit ratio was 99.985%, temp bytes were zero, and waits were dominated
   by client-idle time with small tuple/transaction-id lock waits and negligible
   WAL/IO waits. The database executed roughly 1,125–1,279 transactions/s. More
   connection slots or a larger `shared_buffers` would not remove that work.

The two-core cell is a **resource-sensitivity operating point**, not a clean
single-variable experiment: it also changed the offered rate, service placement
and generator in-flight cap (8 to 16). The one-core 20/20 pilot used in-flight
8. A future one-core 20/20 cell with in-flight 16 would separate the generator
cap from the database saturation. Until then, the evidence supports the
database explanation without isolating every contribution.

## The failure that made the result honest

The 20/20 one-core pilot is kept in the archive with 287 skipped offers, 220 of
them in the measured window. It is not deleted, not rerun until green, and not
used as a baseline. The frozen rule did its job: the generator and database were
saturated, so the p99 was not a service result. A benchmark that only keeps the
green run teaches nothing about where the limit is.

The one-core 20/10 cell also has a single warmup-only skip in repetition 501.
The analysis records both `invalid=True` (any skip in the run) and
`measure_invalid=False` (no skip in the measured window). That distinction is
deliberate: hiding the warmup skip would overstate cleanliness; treating it as a
measured failure would discard a valid window. The report states both.

## Reading the code

Start at the command line and follow one scheduled write and one reader.

| Path | What to read |
| --- | --- |
| [cmd/f3load/main.go](../../cmd/f3load/main.go) | `send` and `read` subcommands; the harness is a separate client binary, not the engine. |
| [internal/f3/clock_linux.go:21](../../internal/f3/clock_linux.go#L21) | `clock_gettime(CLOCK_MONOTONIC)` in nanoseconds; the one host clock. |
| [internal/f3/records.go:16](../../internal/f3/records.go#L16) | Write/fetch/recipient/event records and the JSONL writer. |
| [internal/f3/send.go:27](../../internal/f3/send.go#L27) | `RunSend`: Poisson/fixed schedule, bounded in-flight pool, skipped-offer records, run events and `send.done`. |
| [internal/f3/send.go:182](../../internal/f3/send.go#L182) | `sendOne`: the HTTP send, ACK time, canonical `seq`/message ID, body hash. |
| [internal/f3/read.go:46](../../internal/f3/read.go#L46) | `RunRead`: one WebSocket reader per identity, readiness, drain. |
| [internal/f3/read.go:135](../../internal/f3/read.go#L135) | `readerLoop`: dedicated read goroutine, `ready`, hint handling, ticker-based `send.done` check. |
| [internal/f3/read.go:340](../../internal/f3/read.go#L340) | `catchUp`: contiguous apply, retry after an empty page, fetch/recipient records. |
| [internal/f3/read.go:453](../../internal/f3/read.go#L453) | `fetchHistory`: authorized `GET ...?after=<cursor>&limit=`. |
| [scripts/f3.1/prepare_run.py:121](../../scripts/f3.1/prepare_run.py#L121) | Provisioning, tokens, private config, public manifest and cpuset/max-in-flight input. |
| [scripts/f3.1/run_pilot.sh:13](../../scripts/f3.1/run_pilot.sh#L13) | The measurement approval guard; no timed run starts without `F3_MEASUREMENT_APPROVED=1`. |
| [scripts/f3.1/run_pilot.sh:130](../../scripts/f3.1/run_pilot.sh#L130) | Cpuset application; [line 168](../../scripts/f3.1/run_pilot.sh#L168) collector, [180](../../scripts/f3.1/run_pilot.sh#L180) readers, [195](../../scripts/f3.1/run_pilot.sh#L195) parity, [211](../../scripts/f3.1/run_pilot.sh#L211) generator. |
| [scripts/f3.1/collect_metrics.py:157](../../scripts/f3.1/collect_metrics.py#L157) | PostgreSQL wait/transaction sampling; [line 227](../../scripts/f3.1/collect_metrics.py#L227) Redis `INFO`/`PUBSUB`, [line 294](../../scripts/f3.1/collect_metrics.py#L294) the loop. |
| [scripts/f3.1/parity_syncers.py:32](../../scripts/f3.1/parity_syncers.py#L32) | Five reference `RoomSyncer` clients; readiness, catch-up, records. |
| [docs/experiments/f3.1/analysis/analyze.py:318](../experiments/f3.1/analysis/analyze.py#L318) | The join, flags, percentiles, per-core CPU and headroom. |
| [docs/experiments/f3.1/analysis/analyze.py:139](../experiments/f3.1/analysis/analyze.py#L139) | Nearest-rank percentiles; [line 186](../experiments/f3.1/analysis/analyze.py#L186) message-cluster bootstrap. |
| [docs/experiments/f3.1/analysis/aggregate_cell.py:109](../experiments/f3.1/analysis/aggregate_cell.py#L109) | Cell medians/ranges and figure; no pooled deliveries. |
| [docs/experiments/f3.1/analysis/test_analysis.py:45](../experiments/f3.1/analysis/test_analysis.py#L45) | Hand-computable fixture; [line 288](../experiments/f3.1/analysis/test_analysis.py#L288) deleted/duplicated/extra/malformed negative tests. |
| [compose.yaml:56](../../compose.yaml#L56) | The lab-only read-only Redis `monitor` ACL user; [scripts/prepare.sh:19](../../scripts/prepare.sh#L19) its password. |

The harness lives in `internal/f3` but the production `messaging` binary does
not import it: `go list -deps ./cmd/messaging` contains no `internal/f3`. The
only shared-runtime change is the read-only Redis observer user used by the
collector; the engine paths, schema and wire contract are unchanged.

## Local drills

1. **Prove the analysis on the fixture.** Run `make f3-fixture`, open the
   fixture `writes.jsonl`, `fetches.jsonl` and `recipients.jsonl`, and hand
   compute the four send→body values. Then inspect `recipients.csv` and
   `percentiles.csv`. Explain why the first fetch for the missing-fetch case is
   not a completion.
2. **Delete a record.** In a temporary copy of the fixture, remove one
   recipient record and run `analyze.py`. Find the `missing` flag and the
   `missing_measure` count. Do the same for a deleted fetch record and a
   duplicated recipient record. The pipeline must never fill the gap.
3. **Extract the real archive.** Extract
   `f3.1-evidence-20261206.tar.gz` to `.local/f3.1/restore`, run
   `sha256sum -c checksums.sha256` in one run, then regenerate that run and the
   relevant cell. Compare the regenerated `cell.json` with the committed one.
4. **Read a headroom block.** In `f3.1-pilot-a-001` find `skipped_measure=220`
   and `invalid=True`; in Cell A find the rep 501 `skipped_warmup=1`,
   `invalid=True`, `measure_invalid=False`; in Cell B find zero skips and
   `DB/core` about 50%. Explain why the first p99 is not a baseline.
5. **Watch the hint vs body split.** In Cell A's `summary.json`, compare
   `hint_latency_ns` and `hint_to_body_ns` at p50 and p99. Which interval
   dominates the median? Which interval grows at the tail? Does the answer
   change between Cell A and Cell B?
6. **Run a tiny smoke only with approval.** Use the guarded command from
   [the experiment README](../experiments/f3.1/README.md) at 5 readers and
   5 sends/s. Inspect `readers.ready`, `send.done`, `readers.done`, the cell
   flags and the parity check. This is a functional smoke, not a baseline.

## Supervisor walkthrough

1. **Why not measure hint latency?** Because a hint is metadata-only and the
   reader may not have a body. The measured end point includes the authorized
   HTTP fetch and contiguous application; the hint is a diagnostic interval.
2. **Why is the database the bottleneck?** At 20 readers the database executed
   about 1,125–1,279 transactions/s for sends, per-dispatch membership checks
   and history reads. During the one-core 20/20 attempt it used 90.6% of its
   pinned core; the buffer hit ratio was 99.985% and there was almost no I/O, so
   the limit was CPU/transaction scheduling, not memory or connection slots.
3. **Why did two cores help if total database CPU stayed near one core?** The
   work is concurrent backends. One pinned core left no scheduling headroom, so
   backends queued; two cores let independent queries make progress and removed
   the queueing tail. The second core did not halve the work.
4. **What is the strongest counterargument?** The two cells differ in rate,
   cores, service placement and generator in-flight cap. Cell B is an operating
   point, not a single-variable causal proof. A one-core 20/20 cell with in-flight
   16 is the missing control; we did not run it.
5. **What would change the interpretation?** A 20/20 one-core max-16 run with no
   skips but a low p99 would weaken the resource explanation. A body that never
   arrives, a duplicate canonical message, a wrong-room receipt or a reader
   socket loss would falsify correctness. A generator-lag p99 above 10 ms or a
   saturated client would invalidate a cell.
6. **What is the next experiment?** F4 should test whether subscription
   aggregation reaches the reader, not only whether it reduces broker traffic;
   the database was the first limit. A membership cache or change feed, or
   batching the history read, is a separate design question with its own
   revocation and consistency costs. The 50-reader cell, queue saturation and
   replica/issuer/broker faults remain open.

## Limits and status

These results are one 4-vCPU Codespace, loopback TCP, one
API/worker/edge/PostgreSQL/Redis, synthetic identities and bodies, and no TLS,
mobile client, load balancer, replica, issuer outage, broker partition or crash
matrix. The 20/20 one-core pilot is an invalid saturation observation. The
per-recipient p99 is powered per repetition; the per-message p99 is exploratory.
Cell A has one warmup-only skip; every measured window has zero skips. No
comparison against Core or historical B0 is made. The F3.1 engine code is
unchanged; the task branch was pushed only for Codespace execution. The owner
authorized merge/tag on 6 December 2026; the merge is `c08ac4c`, the annotated
tag `f3.1-verified` points at `283ceac`, and main and tag were pushed to origin.
Teach-back remains separate and pending.

**Read next:** the [F3.1 evidence](../engineering/evidence/F3.1.md), the
[blog](../blogs/hint-is-not-the-body.md), the [living report](../reports/standalone-messaging.md),
and the [experiment workspace](../experiments/f3.1/README.md).
