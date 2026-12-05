# F3.1 analysis errata

These corrections apply to the [F3.1 frozen measurements](../runs/f3.1-evidence-20261206.tar.gz).
The archive and its original analysis outputs remain the historical record. The
archive SHA-256 is
`89a8e044cb7995fbf7af58c7f49c52508881596d6ace00569a69ab11b6dc20d6`.

## Per-message p99 confidence interval

The archived bootstrap reused each message's list of recipient latencies when
calculating `bootstrap.per_message_p99_ns`. In the ten accepted repetitions
this produced the same interval as `bootstrap.per_recipient_p99_ns`. The
per-message point estimate already used the maximum across all expected
recipients for each complete message.

The [corrected intervals](corrected/per-message-p99.csv) resample one maximum
per complete measured message, within each repetition. They use 2,000
resamples, seed 12345, nearest-rank p99 within each resample and the nearest-rank
2.5th and 97.5th percentiles of the resampled estimates. Each interval contains
its corresponding point estimate. Each repetition remains below the 10,000
per-message sample threshold, so these estimates are exploratory.

**The headline `scheduled_to_body_ns` is unaffected.** Reanalysis reproduced
the full headline distribution summary, per-recipient interval and per-message
point estimate for every accepted repetition. The headline joins the write's
`scheduled_ns` to the recipient's contiguous `applied_ns`, so hint and fetch
attribution do not enter its calculation.

## Archived hint and fetch diagnostics

The F3.1 reader recorded the time it dequeued a hint for processing. It copied
that timestamp to every body it applied from the resulting fetch and wrote a
fetch row per applied body. If the fetch recovered several bodies, the shared
timestamp could precede a later body's send or ACK. There are 3,512 such
before-send flags in Cell A and 4,704 in Cell B, and 28,256 before-ACK flags
across both cells. All the before-ACK flags occur in shared-timestamp groups.
The records cannot identify which, if any, reflect a genuine matching hint
before ACK. Deduplicating fetches by run, repetition, room, recipient, request
start and request end yields 43,913 requests from 147,980 rows in Cell A and
57,822 requests from 299,060 rows in Cell B.

The following proxies group all completed rows with a non-null hint by
`(run_id, rep, room_id, recipient, hint_ns)` and join to successful writes by
`(run_id, rep, room_id, seq)`. Each proxy uses only rows whose write phase is
`measure` and whose `hint_ns >= ack_ns`. The unique proxy requires exactly one
distinct sequence in the group. The lowest-sequence proxy selects the group's
smallest sequence, including singleton groups. Both report nearest-rank p50
for `hint_ns - send_start_ns`.

| Run | Unique n | Unique p50 (ms) | Lowest-sequence n | Lowest-sequence p50 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Cell A 501 | 1,109 | 165.173 | 6,979 | 265.900 |
| Cell A 502 | 1,117 | 174.359 | 6,948 | 273.735 |
| Cell A 503 | 1,159 | 187.357 | 7,040 | 261.623 |
| Cell A 504 | 903 | 193.579 | 7,029 | 267.363 |
| Cell A 505 | 1,001 | 163.866 | 7,033 | 270.525 |
| Cell B 601 | 668 | 84.094 | 9,368 | 248.842 |
| Cell B 602 | 706 | 98.681 | 9,228 | 257.672 |
| Cell B 603 | 758 | 101.530 | 9,115 | 258.574 |
| Cell B 604 | 716 | 98.092 | 9,014 | 250.415 |
| Cell B 605 | 934 | 99.557 | 9,379 | 246.390 |

The audit's 265.9–267.4 ms and 248.8–257.7 ms values match the
lowest-sequence proxy in the cited repetitions. That proxy selects the
earliest body in a batch even when a later sequence could have triggered it.
A unique timestamp removes shared timestamps from the sample but can still
belong to a hint targeting a different sequence, such as an earlier page of
a catch-up. The archive has no triggering sequence or frame-read timestamp
to recover the actual end-to-end hint latency.

## Future run analysis

The future reader records when the WebSocket read returns and attaches that
time only to the completed sequence that triggered catch-up. Other bodies from
the same request carry a null hint timestamp. Each request produces one fetch
row keyed by the target sequence. Its optional `applied_through` field records
the inclusive last contiguous result, so that analysis can link the same
request to every body applied after its exclusive `after` cursor. An unchanged
cursor marks a request that applied no body. The analyzer still accepts the
archived per-message fetch rows.

The new collector marks the measure-window headroom policy and samples swap
counters from `/proc/vmstat`. The analyzer uses the generator's scheduled
`[warmup_end_ns, measure_end_ns)` interval for sampled container CPU and
PostgreSQL waits. It divides a container or affinity group's CPU by its
logical CPU count and checks the mean against 80%. This measures the group's
average utilization and cannot resolve uneven load on individual logical
CPUs. Wait fractions weight each PostgreSQL sample by its number of client
backends and exclude idle `ClientRead` from the numerator. The policy also
checks swap counter growth between the first and last samples inside the
window, the host-qualification fsync median, and Go reader socket losses or
reconnects over the baseline. Swap activity between the endpoints and the
nearest samples is outside that counter comparison. Missing required
telemetry invalidates the strict headroom result.

Reanalysis of archived runs uses the legacy validity rule by default and adds
measure-window diagnostics when timestamps exist. Future pilot runs enforce
the new policy and log the Go toolchain and guest CPU topology. Set
`COLLECTOR_CPUSET` and `PARITY_CPUSET` before a future run to pin those two
processes and record their placement.

## Reproduce from the repository root

```bash
(
  set -e
  archive=docs/experiments/f3.1/runs
  restore=$(mktemp -d)
  output=$(mktemp -d)
  (cd "$archive" && sha256sum -c f3.1-evidence-20261206.tar.gz.sha256)
  tar -xzf "$archive/f3.1-evidence-20261206.tar.gz" -C "$restore"
  for run in "$restore"/f3.1-baseline-5* "$restore"/f3.1-b2c-6*; do
    (cd "$run" && sha256sum --quiet -c checksums.sha256)
    python3 -B docs/experiments/f3.1/analysis/analyze.py \
      --run-dir "$run" --out "$output/${run##*/}"
  done
  python3 -B docs/experiments/f3.1/analysis/corrected/recompute_hint_proxies.py "$restore"
  for prefix in f3.1-baseline- f3.1-b2c-; do
    python3 -B docs/experiments/f3.1/analysis/aggregate_cell.py \
      --runs-dir "$restore" --prefix "$prefix" --out "$output/${prefix}cell"
  done
  printf 'Reanalysis and figures: %s\n' "$output"
)
```

The reanalysis writes `bootstrap.per_message_p99_ns` and
`per_message.scheduled_to_all_ns.p99` under the temporary output directory.
The final loop reads the archived run summaries to reproduce the figures.
