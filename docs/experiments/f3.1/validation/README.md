# F3.1 post-acceptance validation pilot

Status: **FUNCTIONAL VALIDATION ONLY; NOT A BASELINE OR PERFORMANCE RESULT.**
Run `f3.1-validation-20261205T204213Z` on the Codespace host
`codespaces-874a57` at commit `feda339` (the accepted, tagged baseline). It
exercises the corrected reader instrumentation, one-fetch-per-request
attribution, collector/parity affinity and the measure-window headroom policy.
It is deliberately tiny and underpowered; its p99 is not a service result.

The local host used for the audit remediation failed host qualification
(1.6 GiB available, active swap, 36% busy), so the pilot ran on the Codespace.
The fresh 30 s host qualification was **PASS**: 14.4 GiB available, 1.8% busy,
no swap activity, fsync median 1.67 ms; the memory and idle-load checks
reported warnings only.

## Command

```bash
F3_MEASUREMENT_APPROVED=1 \
RUN_ID=f3.1-validation-20261205T204213Z \
RUN_DIR=.local/f3.1/runs/f3.1-validation-20261205T204213Z \
READERS=3 RATE=2 WARMUP=5 MEASURE=15 DRAIN=5 SEED=999 REP=0 MAX_IN_FLIGHT=4 \
DB_CPUSET=0 API_CPUSET=1 EDGE_CPUSET=1 WORKER_CPUSET=2 REDIS_CPUSET=2 \
GENERATOR_CPUSET=2 READER_CPUSET=3 COLLECTOR_CPUSET=2 PARITY_CPUSET=3 \
HOST_REPORT=.local/host-qualify-validation.json \
bash scripts/f3.1/run_pilot.sh
```

Use a new `RUN_ID` and a fresh host qualification to reproduce. Run IDs and run
directories are immutable.

## Result

| Check | Outcome |
| --- | --- |
| Writes / recipient bodies | 32 / 96 total, 75 measured |
| Missing, duplicate, extra, errors | 0 / 0 / 0 / 0 |
| Python parity | 160 records, 5 readers, 0 missing/extra/duplicate, contiguous, `ok=true` |
| Fetch rows | 78 requests for 96 recipient rows; 16 requests returned more than one message |
| `applied_through` | present on 78/78 fetch rows |
| `hint_before_send` flags | 0 |
| `hint_before_ack` | 0 |
| `go version` | `go1.25.14 linux/amd64` |
| Collector / parity affinity | recorded and applied (`collector_cpuset=2`, `parity_cpuset=3`) |
| Headroom policy | `measure-window-v2` |
| Measure-window DB CPU | 7.37% mean / 14.25% max |
| Additional headroom checks | PostgreSQL non-idle wait 0, swap 0, fsync 1.669 ms, socket losses 0 |
| `invalid` / `measure_invalid` | false / false |
| `run_pilot.sh` exit / checksums | 0 / `sha256sum -c` OK |

## What it verifies

- The reader timestamps the WebSocket frame read, not the later dequeue.
- Only the sequence that triggered a catch-up carries a hint timestamp. The
  other bodies from the same request carry `hint_ns = null`.
- A request produces one fetch row with an `applied_through` range, not one
  fetch row per applied body (78 rows versus 96 recipient rows; 16 requests
  returned more than one body).
- The accepted-cell instrumentation defect is absent here: zero
  `hint_before_send` and zero `hint_before_ack` flags.
- The strict measure-window policy is active and the additional telemetry is
  present; the tiny run itself is not invalidated by headroom.
- The runner records the Go toolchain and collector/parity affinity.

There are 21 null-hint recipient rows in warmup/initial catch-up and 3 null
hint rows at the final sequence (32), one per Go reader, from the drain
catch-up. Those are expected no-hint fetches, not piggybacked messages. The
other 75 measured recipient rows have non-null hints.

## Non-claims

No performance, tail-latency, throughput, capacity or Cell A/B comparison is
claimed. The p99 is underpowered at 75 measured recipients and is
`underpowered=true` in the summary. The original 20-reader Cell A/B runs remain
the measured baseline; this run only validates the corrected harness path.

## Artifacts

The run is committed at
[`f3.1-validation-20261205T204213Z`](f3.1-validation-20261205T204213Z/). Its
[`analysis/summary.json`](f3.1-validation-20261205T204213Z/analysis/summary.json),
[`analysis/parity.json`](f3.1-validation-20261205T204213Z/analysis/parity.json),
[`run/environment.txt`](f3.1-validation-20261205T204213Z/run/environment.txt)
and [`manifest.json`](f3.1-validation-20261205T204213Z/manifest.json) record
the parameters, host and outcomes. The run's `checksums.sha256` covers every
other file; `sha256sum -c checksums.sha256` passes from the run directory.

The matching host qualification report and the original `.local` run copy were
kept outside git; the Codespace was stopped after the artifacts were copied.
The tag `f3.1-audited` remains at `feda339`; this validation is a
post-acceptance addendum, not a moved tag.
