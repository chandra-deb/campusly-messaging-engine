# Chapter 5: Measuring the Last Mile

**Complete-body availability, generator headroom and the database limit**

Status: **F3.1 MEASURED, VERIFIED, OWNER-AUTHORIZED, MERGED AND PUSHED;
OWNER-ACCEPTED 6 DECEMBER 2026; TEACH-BACK, ACADEMIC REVIEW, SUBMISSION AND
PUBLICATION PENDING.** Measurement code
`d5196c5` (one-core cells, pilots and smoke) and `a6cae93` (two-core resource
cell and per-core CPU accounting); evidence and analysis freeze `ba58673`; full
record in the [F3.1 evidence](../engineering/evidence/F3.1.md). The owner
authorized merge/tag on 6 December 2026. The original baseline merge is
`c08ac4c`; the annotated tag `f3.1-verified` points at `283ceac`; the original
push left `origin/main` at `14984ee`. The audit remediation is pushed at
`feda339` with `f3.1-audited`. An independent Gemini 4 Neon
(xhigh) audit and GPT-6.2 Sol cross-check corrected pilot-derived Cell B
figures, an invalid per-message bootstrap interval and a batch-trigger
instrumentation limitation; the complete-body headline stands. The audit
remediation is owner-accepted, merged at `87eb86e` and pushed at `feda339`;
the annotated tag `f3.1-audited` is at `feda339`, `f3.1-verified` remains at
`283ceac`, and a post-acceptance functional validation run exercised the
corrected harness without moving the tag.

Earlier chapters ended at a mechanism: a durable message, an outbox row, a
metadata-only hint, an authenticated socket. This chapter asks the next
question, the one a reader actually cares about:

> When the sender is told the message is committed, how long until another
> authorized person has the **whole body** in front of them, and what is the
> first thing that stops it from being fast?

The short answer is uncomfortable and useful. A hint is not a body. At 20
readers, the database — not the socket, not Redis, not the worker — was the
first limit. The complete-body median was 245 ms in the one-core 10/s cell and
187 ms in the two-core 20/s cell. A batch-trigger diagnostic initially put the
median in the worker/hint path, but an audit found that the reader stamped one
hint onto every message in a multi-message fetch, so that split is not a clean
per-message decomposition; the end-to-end wait is the defensible result, and
the history fetch still grew a tail under database contention. A 20/20 one-core
run saturated the database and is preserved as invalid; giving PostgreSQL a
second core made the same 20/20 load stable and faster.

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
repetition has only 1,160–2,433 messages (5,930 total in Cell A, 11,942 in Cell
B) and repetitions are not pooled. The archived per-message bootstrap interval
was invalid; corrected intervals are in the F3.1 evidence. The cell figures are
committed under [Cell A](../experiments/f3.1/cells/f3.1-baseline-cell/cell.md) and
[Cell B](../experiments/f3.1/cells/f3.1-b2c-cell/cell.md).

Three findings carry into the report:

1. **The database is the first limit.** At 20/20 with one core the preserved
   pilot used 90.6% of that core; 220 measured offers were skipped and p99
   reached 1.03 s. At 20/10 one core Cell A used 62.9% (whole-run average; 63.9%
   measure-window median) and p99 was 619 ms. At 20/20 with two cores Cell B
   used 50.1% per core (49.4–52.0%) and about 1.00 cores in total; p99 was
   474 ms.
2. **The hint is not the body.** The complete-body median is 245 ms in Cell A
   and 187 ms in Cell B. The batch-trigger diagnostic reports send→hint p50
   194.5/160.7 ms and hint→body p50 16.2/9.4 ms, with hint→body p99
   230.9/148.4 ms. It is **not** a clean per-message split: 70.4%/80.7% of
   completions piggyback on a multi-message fetch, and the triggering hint was
   stamped on every message in the batch. The end-to-end wait and the
   history-fetch tail stand; the exact median attribution does not.
3. **Resource allocation, not connection tuning, is the lever.** The accepted
   cells' buffer hit ratios were 99.91–99.96% (A) and 99.81–99.90% (B); the
   99.985% figure belongs to the saturated pilot. Temp bytes were zero, and the
   accepted cells' waits were dominated by client-idle time with 0.5–4.2%
   non-idle samples and small tuple/transaction-id lock counts. Measure-window
   transaction rates were about 689–715/s (A) and 1,238–1,294/s (B). More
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
| [internal/f3/records.go:13](../../internal/f3/records.go#L13) | Write/fetch/recipient/event records and the JSONL writer. |
| [internal/f3/send.go:27](../../internal/f3/send.go#L27) | `RunSend`: Poisson/fixed schedule, bounded in-flight pool, skipped-offer records, run events and `send.done`. |
| [internal/f3/send.go:182](../../internal/f3/send.go#L182) | `sendOne`: the HTTP send, ACK time, canonical `seq`/message ID, body hash. |
| [internal/f3/read.go:46](../../internal/f3/read.go#L46) | `RunRead`: one WebSocket reader per identity, readiness, drain. |
| [internal/f3/read.go:135](../../internal/f3/read.go#L135) | `readerLoop`: dedicated read goroutine, `ready`, hint handling, ticker-based `send.done` check. |
| [internal/f3/read.go:341](../../internal/f3/read.go#L341) | `catchUp`: contiguous apply, retry after an empty page, fetch/recipient records. |
| [internal/f3/read.go:435](../../internal/f3/read.go#L435) | `fetchHistory`: authorized `GET ...?after=<cursor>&limit=`. |
| [scripts/f3.1/prepare_run.py:121](../../scripts/f3.1/prepare_run.py#L121) | Provisioning, tokens, private config, public manifest and cpuset/max-in-flight input. |
| [scripts/f3.1/run_pilot.sh:13](../../scripts/f3.1/run_pilot.sh#L13) | The measurement approval guard; no timed run starts without `F3_MEASUREMENT_APPROVED=1`. |
| [scripts/f3.1/run_pilot.sh:146](../../scripts/f3.1/run_pilot.sh#L146) | Cpuset application; [line 179](../../scripts/f3.1/run_pilot.sh#L179) collector, [194](../../scripts/f3.1/run_pilot.sh#L194) readers, [209](../../scripts/f3.1/run_pilot.sh#L209) parity, [228](../../scripts/f3.1/run_pilot.sh#L228) generator. |
| [scripts/f3.1/collect_metrics.py:205](../../scripts/f3.1/collect_metrics.py#L205) | PostgreSQL wait/transaction sampling; [line 236](../../scripts/f3.1/collect_metrics.py#L236) Redis `INFO`/`PUBSUB`, [line 303](../../scripts/f3.1/collect_metrics.py#L303) the loop. |
| [scripts/f3.1/parity_syncers.py:32](../../scripts/f3.1/parity_syncers.py#L32) | Five reference `RoomSyncer` clients; readiness, catch-up, records. |
| [docs/experiments/f3.1/analysis/analyze.py:429](../experiments/f3.1/analysis/analyze.py#L429) | The join, flags, percentiles, per-core CPU and headroom; [line 382](../experiments/f3.1/analysis/analyze.py#L382) measure-window extraction. |
| [docs/experiments/f3.1/analysis/analyze.py:140](../experiments/f3.1/analysis/analyze.py#L140) | Nearest-rank percentiles; [line 187](../experiments/f3.1/analysis/analyze.py#L187) message-cluster bootstrap. |
| [docs/experiments/f3.1/analysis/aggregate_cell.py:124](../experiments/f3.1/analysis/aggregate_cell.py#L124) | Cell medians/ranges and figure; no pooled deliveries; [line 45](../experiments/f3.1/analysis/aggregate_cell.py#L45) SVG provenance. |
| [docs/experiments/f3.1/analysis/test_analysis.py:46](../experiments/f3.1/analysis/test_analysis.py#L46) | Hand-computable fixture; [line 405](../experiments/f3.1/analysis/test_analysis.py#L405) deleted/duplicated/extra/malformed negative tests. |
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
5. **Audit the hint vs body split.** In Cell A's `summary.json`, compare
   `hint_latency_ns` and `hint_to_body_ns` at p50 and p99. Then inspect the raw
   recipients: group by `(recipient, hint_ns)` and find how many messages share
   one hint timestamp. Why are 70.4% of Cell A and 80.7% of Cell B completions
   piggybacked? Why do 3,512/4,704 `hint_before_send` flags appear, and why
   can the archive not identify which sequence triggered each fetch? Compare the
   unique-timestamp and lowest-sequence proxies in the errata. Explain why the
   end-to-end `scheduled_to_body_ns` stands while the sub-interval split does
   not. This is the drill that would have caught the defect before publication.
6. **Run a tiny smoke only with approval.** Use the guarded command from
   [the experiment README](../experiments/f3.1/README.md) at 5 readers and
   5 sends/s. Inspect `readers.ready`, `send.done`, `readers.done`, the cell
   flags and the parity check. This is a functional smoke, not a baseline.

## Supervisor walkthrough

1. **Why not measure hint latency?** Because a hint is metadata-only and the
   reader may not have a body. The measured end point includes the authorized
   HTTP fetch and contiguous application; the hint is a diagnostic interval.
2. **Why is the database the bottleneck?** At 20 readers the database executed
   about 689–715 transactions/s in Cell A and 1,238–1,294/s in Cell B for sends,
   per-dispatch membership checks and history reads. During the one-core 20/20
   attempt it used 90.6% of its pinned core; the accepted cells' buffer hit
   ratios were 99.81–99.96% and there was almost no I/O, so the limit was
   CPU/transaction scheduling, not memory or connection slots.
3. **Why did two cores help if total database CPU stayed near one core?** The
   work is concurrent backends. One pinned core left no scheduling headroom, so
   backends queued; two cores let independent queries make progress and removed
   the queueing tail. The second core did not halve the work: Cell B used about
   1.00 cores in total.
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

These results are one Codespace with four logical CPUs (two physical cores ×
two SMT threads), 15.6 GiB usable RAM (memory check `warn`), loopback TCP, one
API/worker/edge/PostgreSQL/Redis, synthetic identities and bodies, and no TLS,
mobile client, load balancer, replica, issuer outage, broker partition or crash
matrix. The collector and Python parity clients were unpinned. The 20/20
one-core pilot is an invalid saturation observation. The per-recipient p99 is
powered per repetition; the per-message p99 is exploratory, and the archived
per-message bootstrap interval is invalid (corrected intervals are in the
evidence). Cell A has one warmup-only skip; every measured window has zero
skips. The `send→hint` / `hint→body` split is a batch-trigger diagnostic, not a
per-message decomposition; the complete-body interval stands. No comparison
against Core or historical B0 is made. The F3.1 engine code is unchanged; the
task branch was pushed for Codespace execution, and main and tag were then
pushed. The owner authorized the original merge/tag on 6 December 2026 and
accepted the F3.1 milestone on the same date; the original baseline merge is
`c08ac4c`, the annotated tag `f3.1-verified` points at `283ceac`, and the
original push left `origin/main` at `14984ee`. The audit remediation is pushed
at `feda339` with `f3.1-audited`. Teach-back, academic review, submission and
publication remain separate and pending.

**Read next:** the [F3.1 evidence](../engineering/evidence/F3.1.md), the
[blog](../blogs/hint-is-not-the-body.md), the [living report](../reports/standalone-messaging.md),
and the [experiment workspace](../experiments/f3.1/README.md).
