# F3.1 measurement workspace

Status: **SCAFFOLD, NO MEASUREMENT RUN.** The parity table, record schema,
hand-computable fixture, independent analysis, and Go generator/readers exist.
The host gate passed on the Codespace at
`2026-12-05T11:48:50Z`; no pilot, headroom run, or baseline has been collected.

The [F3.1 brief](../../handoff/F2.2.md#next-milestone-brief-f31--open-loop-load-generator-parity-instrumentation-and-baseline-performance-study)
governs this work. The [experimental protocol](../protocol.md) supplies the
general method. The [parity table](parity.md) and [record schema](record-schema.md)
are frozen with the first manifest.

## Frozen decisions for this experiment

| # | Decision | F3.1 freeze |
| --- | --- | --- |
| 1 | Topology | A2 only: one API, worker, edge, PostgreSQL 15.16, Redis 8.6.1, one host, loopback. No HTTP-only control. |
| 2 | Workload | One hot group room. Pilot 20 and 50 readers at 20 sends/s; freeze the largest level that passes headroom. 256 B / 1024 B, 50/50, Poisson, one seed per repetition. 30 s warmup / 120 s measure / 10 s drain. Direct pair is a parity check only; no many-room mix. |
| 3 | Complete-body end point | Per-recipient send -> HTTP history fetch -> contiguous apply is primary. Per-message all-recipients is secondary. Hint latency is diagnostic. Scheduled -> body and actual-send -> body are reported separately. |
| 4 | Client/generator split | Go generator + Go readers (primary) + 5 Python `RoomSyncer` parity clients. Generator and readers are separate processes on different pinned cores. |
| 5 | Instrumentation | Per-write/per-recipient records, generator lag, PostgreSQL waits and transaction counters, Redis `INFO`/`PUBSUB NUMSUB`, edge/worker/API metrics, container CPU/RSS/PIDs, client `getrusage`, reader backlog and slow-consumer closes. All latency on `CLOCK_MONOTONIC` ns. |
| 6 | Sample size / stopping | Five independent seeded repetitions. Per-recipient p99 requires >= 10,000 completions per repetition; per-message p99 is exploratory at 2,400 messages/repetition and uses a message-level cluster bootstrap. Nearest-rank percentiles, 95% bootstrap CI, underpowered flag. A resource-floor or correctness failure invalidates the run and is preserved. |
| 7 | Resources / isolation | Codespace 4 vCPU / 16 GiB. Pin PostgreSQL to core 0; API+edge to core 1; Redis+worker+generator to core 2; readers to core 3. No artificial CPU quotas. Stop unrelated services; record load/steal/fsync per run. |
| 8 | Manifest / evidence / regeneration | Immutable `runs/<run_id>/`; `manifest.json` frozen before traffic; gzipped JSONL raw; pure-stdlib analysis plus fixture and negative tests; commit raw if <= 50 MB gzipped, otherwise keep the raw archive and commit manifest, checksums, and analysis. Every figure cites run ID, Git SHA, manifest hash, raw file and script. |
| 9 | Exclusions | No F4 aggregation, F5 faults/replicas/issuer/broker partition, F7/F8, TLS/mobile/load balancer, schema/wire changes, many-room or direct-room fanout, Redis durability, or PostgreSQL failover. |

A later experiment with different decisions is a **new manifest and new run
IDs**. Do not re-freeze this manifest after looking at results and reuse the
affected trials.

## Layout

```
docs/experiments/f3.1/
  parity.md                 operation-by-operation comparison
  record-schema.md          write/fetch/recipient/metric/event records
  analysis/
    analyze.py              pure-stdlib regeneration
    test_analysis.py        hand-computable fixture + deleted/duplicated tests
    fixtures/hand-computable/
  runs/<run_id>/            immutable per-attempt directory
    manifest.json           public frozen manifest
    host/host-qualify.json  host gate report
    raw/writes.jsonl        one per scheduled send
    raw/recipients.jsonl    one per expected (message, recipient)
    raw/fetches.jsonl       one per fetch attempt per message
    raw/metrics.jsonl       sampled counters
    raw/python-parity.jsonl Python RoomSyncer subset records
    raw/generator-events.jsonl  generator lifecycle and sanitized failures
    raw/reader-events.jsonl     reader lifecycle and sanitized failures
    run/send.done           generator's last seq and timings
    run/readers.ready       all Go sockets admitted
    run/readers.done        Go readers drained
    run/python.ready        all Python parity syncers admitted
    run/python.done         Python parity subset drained
    logs/                   generator, readers, parity, collector, Compose
    analysis/               summary.json, parity.json, CSV tables, SVG CDF
    checksums.sha256
```

The private harness config (bearer tokens) lives outside the run directory at
`.local/f3.1/<run_id>/run.json`, mode 600, and is never committed.

## Non-measurement checks

```bash
make f3-fixture       # fixture, negative tests, and a regenerated CDF
make f3load           # build .local/f3load
make check            # Go, SDK and F3.1 analysis tests
```

The fixture is hand-computable. It contains a hint before the sender ACK, a
first history fetch that misses the just-committed message, and a second fetch
that completes it. `test_analysis.py` also deletes and duplicates a recipient
record and a fetch record to prove the analysis reports them instead of
smoothing them.

## Measured runs

**Do not run these without the owner's explicit approval.** The script refuses
unless `F3_MEASUREMENT_APPROVED=1`; the tree must be clean and the host gate must
be `PASS`.

```bash
F3_MEASUREMENT_APPROVED=1 RUN_ID=f3.1-pilot-$(date -u +%Y%m%dT%H%M%SZ) \
  READERS=20 RATE=20 WARMUP=30 MEASURE=120 DRAIN=10 SEED=101 REP=0 \
  bash scripts/f3.1/run_pilot.sh
```

The script:

1. checks the host gate and clean tree;
2. starts the disposable Compose stack and waits for API, worker and edge;
3. pins the five services to cores 0-2 and leaves core 3 for readers;
4. provisions a fresh private/managed group with the sender, the Go readers and
   five Python parity identities;
5. starts the metrics collector, then the Go readers, waits for
   `readers.ready`, then starts the Python parity syncers and waits for
   `python.ready`;
6. starts the generator on core 2;
7. waits for `send.done`, the Go reader drain, the Python parity drain, and the
   collector stop;
8. stops the stack, runs `analyze.py` and `check_parity.py`, and writes
   `checksums.sha256`.

Preserve the run directory even when it fails. A missing hint or a failed fetch
is a result. Do not rerun until green and delete the failure.

## Analysis and regeneration

```bash
python3 docs/experiments/f3.1/analysis/analyze.py \
  --run-dir docs/experiments/f3.1/runs/<run_id> \
  --out docs/experiments/f3.1/runs/<run_id>/analysis
```

The analysis reads only the manifest and raw JSONL. It reports missing,
duplicate and extra records, missing fetches, hint-before-ACK cases, fetch
counts, per-recipient and per-message percentiles, bootstrap CIs, and an
underpowered flag. The warmup phase is excluded from the headline; the
`by_phase` block keeps it visible.

## Headroom rule

A run is invalid for a causal or baseline claim when any of the following is
observed and not explained by a recorded design choice:

- generator lag p99 above 10 ms, or any skipped offer because `max_in_flight`
  was exhausted;
- a pinned CPU sustained above 80% for the measured window;
- PostgreSQL wait events above 10% of sampled client backends;
- swap activity, or fsync median above 2 ms;
- any correctness failure: missing body, duplicate canonical message,
  wrong-room receipt, or a reader socket loss during the baseline.

The pilot decides whether 20 or 50 readers at 20 sends/s is the frozen baseline
level. Lower the rate or reader count, record why, and preserve the failed
pilot.
