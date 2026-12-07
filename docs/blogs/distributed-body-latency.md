# A benchmark that spans machines can still use one clock

The first local benchmark took its start time in the process that scheduled
the writes and its end time on the same Linux host, when a reader applied the
whole canonical body. Moving PostgreSQL, Redis and the socket edge onto
separate guest machines made it tempting to stitch their event logs into one
timeline. That would be a different measurement. A user waits through ingress,
publication, authorization, history fetch and client processing; each stage
can queue, and the wait includes the real network path. Wall clocks that agree
to the millisecond still disagree about which machine's timestamp belongs on
which hop.

The F3.2 lab kept the user's clock, not the machines'. Its sender and its 200
measured readers run in one Linux generator process. Every offered write has
a due time on a monotonic clock. A completion is stamped when the reader
applies the verified canonical body in order — scheduled send to contiguous
body applied, across five disposable guests. Server telemetry describes what
happened during the run; its local durations diagnose contention, but a
four-sample empirical `sync_uncertainty_ns` bounds how confidently any host
sample can be aligned with the generator's timeline. That is the whole trick:
**a benchmark that spans machines can still use one clock, as long as the
machine boundary is a stated uncertainty rather than a silent join.**

## Why one clock, and why a bounded uncertainty

The generator is open-loop: it offers `200 readers × 5 sends/s` on a fixed
schedule, with a 30 s warmup, a 120 s measure window and a 10 s drain. Because
the same process stamps the due time and the applied time, the interval
includes scheduling lag, network transit, pool queueing, outbox latency,
history fetch and client work. It also includes anything the service cannot
hide. We measure generator lag separately (`p99 = 18–24 ms` in the hot cell,
sub-millisecond to low milliseconds at the p50), so a client that fell behind
its own schedule is visible rather than folded into a service claim.

Cross-VM NTP would be the tempting shortcut. It is also the wrong instrument.
Stepping a guest clock backwards can turn a positive latency into a negative
one; a few milliseconds of offset between the API guest and the generator
guest is enough to move a p50. The manifest therefore forbids NTP steps and
steal above 1%, and the analyzer refuses telemetry that cannot show its
sample boundaries. The `4`-sample empirical `sync_uncertainty_ns` is a
measured bound on the residual alignment error, not an assumption that the
hosts agree. It is what permits a statement like "this query ran during the
measure window" without pretending we know its exact nanosecond relative to
a reader's completion.

A round-trip probe gives the network a contemporaneous measurement of its own.
A fresh TLS handshake exercises a different path from a connection-reused
history GET, and a WebSocket frame does not travel through the same
request/response sequence as either. We never subtract a ping from a latency
percentile: that would assume a stable relationship the experiment cannot
test. We keep the measured wait and the network observations side by side.

## The pilot that explained a scary tail

Before any baseline was frozen, the 13-trial pilot ladder ran a telemetry
observer A/B at `100×5` in the hot room. `overhead-on` reported
`p50=220.9 / p95=442.8 / p99=832.6 ms`; `overhead-off` reported
`207.8 / 360.4 / 431.5 ms`. The obvious story — the collector added a tail —
was wrong.

`probe-generator` was polling a static `GET /` → `404` on the managed ingress
throughout the window. During `overhead-on` it caught a brief external
Freestyle TLS ingress jitter burst around `08:00 UTC`: ten probes at 50 ms or
above, peaking at **`tls=372.3 ms` and `http_total=547.5 ms`**. Server-side
work did not move: API history p99 was `97.2 ms` versus `95.8 ms` on the clean
`100×5 C` run, Edge revalidation p99 `94.5 ms` versus `95.0 ms`, and client
CPU `11.86 s` ON versus `12.01 s` OFF. The clean-ingress telemetry-ON cell
(`p50=203.8 / p99=387.6 ms`) matched or beat telemetry-OFF
(`207.8 / 431.5 ms`). The collector was innocent; the shared ingress was not.

That episode is why the baseline uses continuous external probes and
randomized paired C/D blocks. A single unpaired cell at the wrong minute
would have published an 832 ms p99 as a service result. The probe is not
decoration — it is the instrument that keeps an external event from being
misattributed to our own code.

## What the ten trials actually measured

The owner-approved frozen manifest ([manifest.json](../experiments/f3.2/manifest.json))
fixed Option A: `200 readers × 5 sends/s`, stock Go DB pools (`api 16/4`,
`edge 12/4`, `worker 4/2`), fixed arrivals, 128-byte bodies, five balanced
randomized paired C/D blocks with seeds `3001..3005`, and Redis capped at
`1.0 vCPU / 2 GiB`. Every trial reset PostgreSQL and Redis cleanly first.
All ten valid `accepted_candidate` trials passed telemetry `7/7` under the
strict Redis cap; **675,000 of 675,000 measure bodies** were verified applied
(`600,000` in the hot-room cell, `75,000` in the balanced cell), with zero
skipped offers, zero missing or mismatched bodies and zero slow-consumer
closes.

| Cell | Layout | p50 median | p95 median | p99 median | Measure bodies |
| --- | --- | ---: | ---: | ---: | ---: |
| C | 200 readers, 1 hot room | **230.7 ms** | **388.0 ms** | **507.9 ms** | 600,000 |
| D | 200 readers, 8 balanced rooms | **196.7 ms** | **329.6 ms** | **360.6 ms** | 75,000 |

Each cell statistic summarizes five independent per-trial nearest-rank
percentiles; recipients are never pooled across trials. The paired result is
sharper than the cell medians: **5 of 5 blocks had C slower than D** at p50,
p95 and p99, with median deltas of **+34.2 / +58.4 / +103.4 ms**. Restricting
to strictly same-window blocks (1, 3 and 4) leaves those medians unchanged at
`+34.2 / +58.4 / +103.4 ms`. Substituting the preserved Window 1 `C-r2`
attempt (which completed all `120,000` bodies but lost a telemetry stop
sample to a controller `URLError`) for the Window 3 `C-r2` run also leaves the
cell medians at `230.7 / 388.0 / 507.9 ms` and the paired medians at
`+34.2 / +58.4 / +103.4 ms`. The conclusion does not depend on which window
or which interrupted attempt you keep.

Eight of the ten trials matched all six Gate 5 conservation counts to the
exact integer. On `C-r0` (`149,999` outbox subscriber deliveries/frames,
`149,908` WS hints) and `C-r3` (`149,975` outbox subscriber deliveries,
`149,974` frames, `149,880` WS hints; `750/750` outbox publishes complete on
both), raw `recipients.jsonl` confirms that all `200/200` readers applied the
final `seq=750` body via `trigger="recovery"` (triggered on `senderDone` /
piggyback history fetch) and cleanly closed their WebSockets before the worker
and edge finished delivering the final hint — a `≤0.08%` (`0.061%`/`0.080%`)
clean-shutdown tail while `100%` of bodies were independently verified. No
passing trial was re-run and no failed attempt was dropped.

## The twist nobody guessed before reading `pg_stat_statements`

The obvious suspect for a hot room is the broker. Redis was capped at
`1.0 vCPU / 2 GiB` precisely to make saturation visible. It never came close:
**5.0%–6.1%** of its vCPU cap in Cell C (`2.2%–2.8%` in Cell D), `1.42–1.44 MiB`
peak heap, `320 KiB/s` outbound. Edge hint writes averaged `~0.05 ms`
(`p99 ≈ 0.496 ms`). One hundred and fifty thousand fanout frames per trial
did not make Redis the line.

PostgreSQL's SQL was barely working either. Per-hint revalidation averaged
`0.036–0.054 ms` across roughly 117,000 calls; API history fetches averaged
`0.111–0.150 ms` across roughly 82,000–85,000 calls. The full top-statement
set consumed `17.6–22.1 s` of execution in a 117 s window — under `5%` of the
4-vCPU PostgreSQL guest — with a `0.99998` cache hit ratio and zero
deadlocks. Query time was not the bottleneck.

Then `sql.DBStats` explained the handler means. Stock Go
`database/sql` sets `MaxIdleConns=4` far below `MaxOpenConns`, so connections
are closed almost as fast as they are opened: **`~62–76` idle closes and
backend re-forks per second** (`api 44–47/s` + `edge 29–30/s` in Cell C;
`api 32–35/s` + `edge 30/s` in Cell D). PostgreSQL spends its CPU forking and
tearing down backends: kernel `system` CPU is **`25.3%–28.4%` in Cell C,
above `user` CPU at `18.1%–19.6%`**. Under the hot room's 8× fanout, the
`api` (`16/4`) and `edge` (`12/4`) pools accumulate `20.6–32.9 s/s` and
`37.5–39.9 s/s` of acquisition wait, inflating handlers to `37.2–59.7 ms`
(API history) and `41.4–44.4 ms` (Edge revalidation) — roughly **300×–1,000×
the raw SQL time**. The database was cheap; the queue in front of it was not.

That is why one clock mattered so much. These are different machines, with
different local clocks, and the only honest way to say "pool wait is on the
critical path" was to keep the reader's completion on the generator's clock
and treat host samples as bounded, window-scoped evidence.

## What F4 will test

The F4 control study (`A2 vs A3`) is now a falsifiable question rather than a
hunch. A3 room-level subscription aggregation cuts Redis subscriptions from
**200 to 1** and broker frames from **150,000 to 750** per hot-room trial.
Per-hint revalidations and history fetches do not shrink under aggregation,
and the stock `MaxIdleConns=4` pool queueing stays exactly where it is. If
end-to-end latency barely moves while broker work collapses, that is a
result: broker savings do not automatically reach the reader when Go DB pool
contention remains on the critical path. If latency does move, we learn which
share of the hot-room delta was broker work after all. Either outcome lands
with a pinned binary, identical resources, paired blocks and the same clock
discipline.

## Status: owner-accepted distributed A2 baseline

This distributed A2 baseline passed clean-tree verification (`verify_static.py`
`64/64`, `make check`, `make verify` `67/67` at `1ddebb6`), passed fresh
cross-family audits (`PASS`), and was **owner-accepted on 7 December 2026
(`2026-12-07T13:43:07Z`)**. All ten valid trials carry owner `approval.json`
records (`f3.2-owner-approval/v1`), and `aggregate_trials.py --require-approved`
exits `0` with `accepted: true` (`5/5` each) in both Cell C and Cell D. The
baseline is locally merged to `main` and tagged `f3.2-verified` (no push);
F6 coursework assembly, teach-back, publication, and future F4/F5 studies
remain separate.

---

Evidence: [F3.2 verification](../engineering/evidence/F3.2.md) ·
Baseline: [summary](../experiments/f3.2/baseline/summary.json),
[Cells C](../experiments/f3.2/baseline/cells/cell-C/cell.md) and
[D](../experiments/f3.2/baseline/cells/cell-D/cell.md) ·
Teaching: [Chapter 6](../learning/06-one-clock-many-machines.md) ·
Report: [standalone-messaging.md](../reports/standalone-messaging.md) ·
Handoff: [F3.2](../handoff/F3.2.md).
