# F3.1 measurement workspace

Status: **MEASUREMENT COMPLETE; EVIDENCE FROZEN; MERGED AND PUSHED;
OWNER-ACCEPTED 6 DECEMBER 2026; TEACH-BACK, ACADEMIC REVIEW, SUBMISSION AND
PUBLICATION PENDING.** The parity table, record
schema, hand-computable fixture, independent analysis, Go generator/readers,
Python parity subset, and two five-repetition cells exist. The host gate passed
on the measurement host at `2026-12-05T11:48:50Z`. An independent Neon (xhigh)
audit and Sol cross-check corrected Cell B prose figures, the per-message
bootstrap CI and the batch-trigger sub-interval claims; the complete-body
headline stands. See the [F3.1 evidence](../../engineering/evidence/F3.1.md)
and `analysis/ERRATA.md`.

## Accepted cells

| Cell | Readers | Rate | PG cores | p50 | p95 | p99 | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Constrained baseline | 20 + 5 parity | 10/s | 1 | 245 ms | 491 ms | 619 ms | 5/5 measure-valid; one warmup-only skip in rep 501 |
| Resource cell | 20 + 5 parity | 20/s | 2 | 187 ms | 384 ms | 474 ms | 5/5 fully valid; zero skips |

The 20/20 one-core pilot is preserved as an **invalid saturation run** (287
skipped offers, DB at 90.6% of one core, p99 1.03 s). It is not a baseline.
The accepted cells and the failed pilot are all kept; nothing was rerun until
green.

The [F3.1 brief](../../handoff/F2.2.md#next-milestone-brief-f31--open-loop-load-generator-parity-instrumentation-and-baseline-performance-study)
governs this work. The [experimental protocol](../protocol.md) supplies the
general method. The [parity table](parity.md) and [record schema](record-schema.md)
are frozen with the manifests.

## Frozen decisions for this experiment

| # | Decision | F3.1 freeze |
| --- | --- | --- |
| 1 | Topology | A2 only: one API, worker, edge, PostgreSQL 15.16, Redis 8.6.1, one host, loopback. No HTTP-only control. |
| 2 | Workload | One hot group room. Pilot 20 and 50 readers at 20 sends/s; freeze the largest level that passes headroom. 256 B / 1024 B, 50/50, Poisson, one seed per repetition. 30 s warmup / 120 s measure / 10 s drain. Direct pair is a parity check only; no many-room mix. |
| 3 | Complete-body end point | Per-recipient send -> HTTP history fetch -> contiguous apply is primary. Per-message all-recipients is secondary. Hint latency is diagnostic. Scheduled -> body and actual-send -> body are reported separately. |
| 4 | Client/generator split | Go generator + Go readers (primary) + 5 Python `RoomSyncer` parity clients. Generator and readers are separate processes on different pinned cores. |
| 5 | Instrumentation | Per-write/per-recipient records, generator lag, PostgreSQL waits and transaction counters, Redis `INFO`/`PUBSUB NUMSUB`, edge/worker/API metrics, container CPU/RSS/PIDs, client `getrusage`, reader backlog and slow-consumer closes. All latency on `CLOCK_MONOTONIC` ns. |
| 6 | Sample size / stopping | Five independent seeded repetitions. Per-recipient p99 requires >= 10,000 completions per repetition; per-message p99 is exploratory at 2,400 messages/repetition and uses a message-level cluster bootstrap. Nearest-rank percentiles, 95% bootstrap CI, underpowered flag. A resource-floor or correctness failure invalidates the run and is preserved. |
| 7 | Resources / isolation | Codespace with four logical CPUs (two physical cores × two SMT threads) / 15.6 GiB usable (nominal 16 GB; memory check `warn`). Pin PostgreSQL to cores 0,1; API+edge+worker+Redis+generator to core 2; readers to core 3. No artificial CPU quotas. The collector and Python parity clients were not pinned in F3.1; F4+ must pin them. Stop unrelated services; record load/steal/fsync per run. |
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
    aggregate_cell.py       per-repetition cell table and figure
    test_analysis.py        hand-computable fixture + deleted/duplicated tests
    fixtures/hand-computable/
  cells/
    f3.1-baseline-cell/     accepted 20/10 one-core cell: cell.json/md/svg, manifest, checksums
    f3.1-b2c-cell/          accepted 20/20 two-core resource cell: cell.json/md/svg, manifest, checksums
  pilots/
    f3.1-pilot-b2c-001/     small summary of the first two-core pilot (raw kept outside git)
  runs/
    f3.1-evidence-20261206.tar.gz       complete 13-run evidence archive
    f3.1-evidence-20261206.tar.gz.sha256
```

The archive contains the immutable per-attempt directories:

```
<run_id>/
  manifest.json           public frozen manifest
  host/host-qualify.json  host gate report
  raw/writes.jsonl.gz     one per scheduled send
  raw/recipients.jsonl.gz one per expected (message, recipient)
  raw/fetches.jsonl.gz    one per fetch attempt per message
  raw/metrics.jsonl.gz    sampled counters
  raw/python-parity.jsonl.gz  Python RoomSyncer subset records
  raw/generator-events.jsonl.gz  generator lifecycle and sanitized failures
  raw/reader-events.jsonl.gz     reader lifecycle and sanitized failures
  run/send.done           generator's last seq and timings
  run/readers.ready       all Go sockets admitted
  run/readers.done        Go readers drained
  run/python.ready        all Python parity syncers admitted
  run/python.done         Python parity subset drained
  logs/                   generator, readers, parity, collector, Compose
  analysis/               summary.json, parity.json, CSV tables, SVG CDF
  checksums.sha256
```

The complete archive is 35 MiB, below the 50 MB evidence budget. The private
harness config (bearer tokens) lives outside the run directory at
`.local/f3.1/<run_id>/run.json`, mode 600, and is never committed.

Raw files are plain JSONL during collection and gzipped inside the archive.
`analyze.py` and `check_parity.py` read either form.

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

## Post-acceptance validation

[`validation/f3.1-validation-20261205T204213Z`](validation/f3.1-validation-20261205T204213Z/)
is a tiny functional validation of the corrected harness on the Codespace, not
a baseline: 3 Go readers, 2 sends/s, 15 s measure, zero before-send/ACK flags,
one fetch row per request, pinned collector/parity and `measure-window-v2`
headroom. Its p99 is underpowered; see the
[validation README](validation/README.md). The original 20-reader cells remain
the measured baseline.

## Measured runs

**Do not run these without the owner's explicit approval.** The script refuses
unless `F3_MEASUREMENT_APPROVED=1`; the tree must be clean and the host gate must
be `PASS`.

```bash
RUN_ID=f3.1-pilot-$(date -u +%Y%m%dT%H%M%SZ)
F3_MEASUREMENT_APPROVED=1 RUN_ID="$RUN_ID" \
  RUN_DIR=".local/f3.1/runs/$RUN_ID" \
  READERS=20 RATE=10 WARMUP=30 MEASURE=120 DRAIN=10 SEED=101 REP=0 \
  bash scripts/f3.1/run_pilot.sh
```

The two-core resource cell uses the same command with `RATE=20` and:

```bash
DB_CPUSET=0,1 API_CPUSET=2 EDGE_CPUSET=2 WORKER_CPUSET=2 REDIS_CPUSET=2 \
GENERATOR_CPUSET=2 READER_CPUSET=3 MAX_IN_FLIGHT=16
```

The script:

1. checks the host gate and clean tree;
2. starts the disposable Compose stack and waits for API, worker and edge;
3. applies the cpuset mapping (defaults: PG 0, API+edge 1, Redis+worker 2,
   generator 2, readers 3; every role is overrideable);
4. provisions a fresh private/managed group with the sender, the Go readers and
   five Python parity identities;
5. starts the metrics collector, then the Go readers, waits for
   `readers.ready`, then starts the Python parity syncers and waits for
   `python.ready`;
6. starts the generator on the configured generator core;
7. waits for `send.done`, the Go reader drain, the Python parity drain, and the
   collector stop;
8. stops the stack, runs `analyze.py` and `check_parity.py`, and writes
   `checksums.sha256`.

Preserve the run directory even when it fails. A missing hint or a failed fetch
is a result. Do not rerun until green and delete the failure. After the
repetitions, freeze the archive and cells as described in
[F3.1 evidence](../../engineering/evidence/F3.1.md).

## Analysis and regeneration

The complete 13-run evidence archive is committed; extract it before
regenerating a run:

```bash
mkdir -p .local/f3.1/restore
tar xzf docs/experiments/f3.1/runs/f3.1-evidence-20261206.tar.gz \
  -C .local/f3.1/restore
( cd .local/f3.1/restore/f3.1-b2c-601 && sha256sum -c checksums.sha256 )
python3 docs/experiments/f3.1/analysis/analyze.py \
  --run-dir .local/f3.1/restore/f3.1-b2c-601 --out /tmp/f3.1-regenerate-601
```

Run the commands from the repository root; the parenthesised `cd` keeps the
checksum step inside the restored run while the analyzer and cell aggregator
remain repo-root-relative.

The committed cell tables and figures are under `cells/`. They can be
regenerated from the restored runs:

```bash
python3 docs/experiments/f3.1/analysis/aggregate_cell.py \
  --runs-dir .local/f3.1/restore --prefix f3.1-b2c- \
  --out /tmp/f3.1-b2c-cell
```

The analysis reads only the manifest and raw JSONL. It reports missing,
duplicate and extra records, missing fetches, hint-before-ACK cases, fetch
counts, per-recipient and per-message percentiles, bootstrap CIs, and an
underpowered flag. The warmup phase is excluded from the headline; the
`by_phase` block keeps it visible.

## Headroom rule

A run is invalid for a causal or baseline claim when any of the following is
observed and not explained by a recorded design choice:

- generator lag p99 above 10 ms, or any skipped offer in the measured window
  (warmup-only skips are recorded separately);
- a pinned CPU's per-core mean above 80% for the measured window. F3.1's
  `analyze.py` averaged container CPU over the whole run, not the measure
  window; the accepted cells' measure-window medians are 63.9% (Cell A) and
  50.4% (Cell B), so acceptance does not change. F4+ must filter to
  `[warmup_end_ns, measure_end_ns]` and enforce the window;
- PostgreSQL wait events above 10% of sampled client backends. F3.1 checked
  this from the raw metrics but did not enforce it in `headroom.invalid`;
- swap activity, or fsync median above 2 ms. F3.1 checked these from the raw
  metrics but did not enforce them in `headroom.invalid`;
- any correctness failure: missing body, duplicate canonical message,
  wrong-room receipt, or a reader socket loss during the baseline.

The pilot decides whether 20 or 50 readers at 20 sends/s is the frozen baseline
level. Lower the rate or reader count, record why, and preserve the failed
pilot.
