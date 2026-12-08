# Supervisor Walkthrough — Viva Cheat Sheet

**Prepared for Professor Xingpo Ma** · Barmon Chandra Deb · 202353080101 · Introduction to Cloud Computing  
**Public repository:** https://github.com/chandra-deb/campusly-messaging-engine

**Opening (30 s).** “I separated durable message authority from live delivery. PostgreSQL owns the commit, a leased outbox hands a metadata-only hint to ephemeral Redis Pub/Sub, and a read-only WebSocket edge revalidates membership before every write. The headline is bottleneck migration: the broker stays below 6.1% of one vCPU and SQL at most 4.8% of four vCPUs (3.8%–4.7% rounded), while stock Go pool churn dominates handler latency.”

## (a) Flagship empirical finding

At 200 readers and 5 sends/s, one hot room completed **600,000/600,000** measured bodies at median **230.665 / 387.992 / 507.858 ms** (p50/p95/p99); eight balanced rooms completed **75,000/75,000** at **196.713 / 329.586 / 360.577 ms**. All **5/5** paired blocks had `C > D` at every percentile, with a median contrast of **+34.248 / +58.406 / +103.384 ms**. Across both cells, **675,000/675,000** bodies were verified applied: **0** skipped offers, **0** missing/identity/body mismatches, **0** slow-consumer closes, **10/10** telemetry passes (**7/7** checks per trial).

The finding explains why the service is slower when neither backend is near its limit. Redis used **5.0%–6.1%** of its strict 1.0 vCPU cap in the hot cell (**2.2%–2.8%** in balanced), **1.42–1.44 MiB** peak heap across both cells (**1.42 MiB** in Cell C) and **320.0–321.1 KiB/s** outbound. Worker `publish` averaged **0.75–1.16 ms**; edge `hint_write` **0.051–0.054 ms** (p99 **0.496 ms**). PostgreSQL top-statement execution was **17.6–22.1 s across ~117 s**, or **3.8%–4.7%** of four vCPUs, with cache hit **0.999976–0.999978** and **0** deadlocks. Yet `MaxIdleConns=4` forced **62–76 idle closes/s** overall (**73.6–76.2/s** in the hot cell), kernel `system` CPU (**25.3%–28.4%**) exceeded `user` CPU (**18.1%–19.6%**), pool wait reached **20.6–32.9 s/s API + 37.5–39.9 s/s edge**, and handler means rose to **37.2–59.7 ms** (API history) and **41.4–44.4 ms** (edge revalidation), roughly **300×–1,150×** raw SQL time (**312×–397×** API history; **798×–1,146×** edge revalidation).

**Sources:** `docs/experiments/f3.2/baseline/summary.json`; `docs/experiments/f3.2/baseline/cells/cell-C/cell.md`; `docs/experiments/f3.2/baseline/cells/cell-D/cell.md`; `docs/engineering/evidence/F3.2.md`; `internal/storage/outbox.go:49-64`.

## (b) Alternative explanation, ruled out by telemetry

**Alternative:** “The hot room is slower because 200 per-socket subscriptions and 150,000 broker frames saturate Redis or the edge.” Telemetry rejects it. Redis never exceeded **6.1%** of one vCPU; peak heap was **1.42–1.44 MiB**; publish stayed at **0.75–1.16 ms** and hint writing at **0.051–0.054 ms**. A saturated broker would show rising publish latency or CPU near its cap; neither appears. A second alternative, “SQL is slow,” fails too: **3.8%–4.7%** of four vCPUs, sub-millisecond revalidation (**0.036–0.054 ms** in Cell C) and history (**0.111–0.150 ms**), cache hit above 0.99997, zero deadlocks. What remains is idle-connection churn, pool wait, kernel CPU above user CPU, and handler time far above SQL time.

## (c) One preserved failure, handled honestly

The clearest case is `f3.2-cluster-ac-C-r2-s3003-20261207T104601Z` (preserved Window 1 hot-room attempt). The trial finished `trial_exit=0` with **120,000/120,000** bodies, **150,000** outbox deliveries, **149,988** broker frames, **149,938** WS hints, zero skips and zero mismatches, at **237.469 / 405.854 / 519.666 ms**. The controller then hit a transient `URLError` stopping the PostgreSQL observer, so `postgres.jsonl` lacked `sample_stop` and telemetry scored **5/7**. We did not promote it, did not re-run a passing trial, and did not delete it. It is preserved and used only in the substitution check: replacing the Window 3 attempt with it leaves Cell C medians at **230.665 / 387.992 / 507.858 ms** and paired medians unchanged. The other two prepare-stage `URLError` attempts (zero load) are also preserved. The two conservation tails, **0.061%** (`C-r0`) and **0.080%** (`C-r3`), are explained from raw records: all **200/200** readers applied `seq=750` via recovery and closed before the final hint write, with **100%** of bodies verified.

**Sources:** `docs/experiments/f3.2/baseline/preserved-attempts/`; `docs/engineering/evidence/F3.2.md` (“Preserved prior attempts”); `docs/reports/submission/verified_facts.json`.

## (d) One falsifiable next experiment

**H1: pool churn binds handler latency.** Set `MaxIdleConns = MaxOpenConns` (API 16, edge 12), change nothing else, rerun both cells with seeds 3001–3005. If churn is the cause, idle closes/s, PostgreSQL system CPU, pool wait and complete-body p99 all fall together. **Falsifier:** if idle closes fall but p99 stays flat, the pool explanation is wrong. A second test, room-level coalescing (`200 → 1` subscriptions; `150,000 → 750` frames), is predicted to leave p99 near baseline; a large p99 win there would also falsify the pool explanation.

**Sources:** report Section 5.3 and Table 10; `docs/experiments/f3.2/manifest.json` for frozen seeds and pools.

## (e) Six likely oral-defense questions

**Q1. What exactly is your latency number?** Scheduled send to contiguous canonical body applied, per recipient, on one generator `CLOCK_MONOTONIC`; nearest-rank percentiles; cell median of five independent trials. Cell C: **230.665 / 387.992 / 507.858 ms**; Cell D: **196.713 / 329.586 / 360.577 ms**. See `docs/experiments/f3.2/baseline/summary.json`.

**Q2. Is the hot-room difference causal?** No. The contrast is **+34.248 / +58.406 / +103.384 ms**, `C > D` in **5/5** blocks, but fanout and conversation-lock placement change together. Both sensitivity checks preserve it: same-window blocks 1/3/4 (`n=3`) give the same medians; substituting the preserved Window 1 attempt also leaves them unchanged. See `docs/engineering/evidence/F3.2.md`.

**Q3. Is Redis the bottleneck?** No. **5.0%–6.1%** of a 1.0 vCPU cap, **1.42–1.44 MiB** heap, **320.0–321.1 KiB/s** outbound, publish **0.75–1.16 ms**, hint write **0.051–0.054 ms**. See report Table 8 and `docs/experiments/f3.2/baseline/summary.json`.

**Q4. How do you know no bodies were dropped?** **675,000/675,000** verified applied. **8/10** trials match every conservation count exactly (**5/5** D at **18,750/18,750**; **3/5** C at **150,000/150,000**). The exceptions are **0.061%** and **0.080%** clean-shutdown tails; all **200/200** readers applied `seq=750`, and **100%** of bodies were verified. See `docs/engineering/evidence/F3.2.md`, footnote 1; the raw reader records are sealed in the baseline archive listed in Table 11 of the report.

**Q5. What failed, and what did you do?** Three interrupted attempts preserved. The main one is client-valid **120,000/120,000** bodies but missing `sample_stop`, telemetry **5/7**, so not accepted; used only for the substitution check. Two prepare-stage `URLError`s launched zero load. No passing run was repeated. See `docs/engineering/evidence/F3.2.md`.

**Q6. What would falsify your main conclusion?** The H1 pool intervention. If raising idle capacity removes the **62–76** idle closes/s and the kernel-CPU inversion but leaves p99 unchanged, pool queueing is not binding. See `docs/reports/submission/report.md`, Section 5.3 and Table 10.

**Weakest claim, if asked:** the five-VM result is descriptive (`n=5` per cell, one rate, one allocation); Cell C versus D changes two factors; the pool mechanism is inferred from convergent counters, not manipulated. The strongest claims are the **675,000/675,000** conservation ledger, the **5/5** paired ordering under both sensitivity checks, and the measured Redis and SQL headroom.
