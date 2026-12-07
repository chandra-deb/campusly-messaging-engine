# F3.2 trial analysis

Status: **IMPLEMENTED AND TESTED IN ANALYSIS ONLY.** This directory contains the
F3.2 per-trial analyzer, trial-level aggregator, proposed manifest/raw schema,
qualification artifact and owner-approval contract. It does not contain a
measurement run, does not modify the Go harness, and does not start services.
The harness author owns manifest preparation; the schema is a proposal for that
work to align to.

The F3.2 analysis answers three separate questions:

1. **Exactness.** Did every canonical body reach every declared reader exactly
   once, with the sender ACK's message ID, digest and size?
2. **Accounting.** Do offers, writes, canonical history, fetches, recipients,
   reader events and `run/send.done` agree on identities, sequences, windows and
   denominators?
3. **Description.** What are the per-trial nearest-rank p50/p95/p99 and
   completion/offer/body rates, with explicit denominators and retained invalid
   trials?

It deliberately does **not** answer "is this an accepted baseline?" That requires
the separate owner-approval artifact described in
[`qualification.md`](qualification.md).

## Layout

```
docs/experiments/f3.2/analysis/
  analyze.py                    per-trial validation, accounting, latency, qualification
  analyze_telemetry.py          five-host clock alignment, bottleneck and Gate 5 analysis
  aggregate_trials.py           per-trial cell table/figure and acceptance gate
  test_analysis.py              hand-computable, negative, malformed and approval tests
  test_telemetry_analysis.py    clock/cap/Gate 5/telemetry rejection/SVG tests
  record-schema.md              proposed manifest/raw schema and join rules
  qualification.md              criteria, statuses, approval and cell acceptance contract
  fixtures/hand-computable/     two-room synthetic trial with exact expected numbers
```

## Quick start

Analyze the hand-computable fixture:

```bash
python3 docs/experiments/f3.2/analysis/analyze.py \
  --run-dir docs/experiments/f3.2/analysis/fixtures/hand-computable \
  --out /tmp/f3.2-fixture
```

Example output:

```
run: f3.2-fixture-hand-computable rep=0 seed=0 cell=C kind=accepted_candidate
qualification: candidate (eligible_for_owner_approval=True; accepted=false)
offers: 4 (sent 4, failed 0, skipped 0 [measure 0, warmup 0])
canonical: 4 messages; missing 0, unacked 0, extra 0, mismatch 0
recipients: expected 6 (measure 3), verified 6 (measure 3), missing 0
measure cohort: 3 expected; 2 in window; 3 through drain; 0 unverified
latency measure-through-drain: n=3 p50=250000000.0 p95=800000000.0 p99=800000000.0
owner approval required: analysis did not accept this trial
```

Aggregate trials (each with `manifest.json` and `analysis/{summary,flags,qualification}.json`):

```bash
python3 docs/experiments/f3.2/analysis/aggregate_trials.py \
  --runs-dir /path/to/runs \
  --out /tmp/f3.2-cell \
  --cell C
```

Add `--require-approved` to make the command exit `1` unless every
`accepted_candidate` trial has a valid owner approval. Add
`--cell-manifest <path>` to pin the expected run IDs and manifest hashes.

## Companion telemetry analysis

`analyze_telemetry.py` is a separate, pure-stdlib companion to `analyze.py`.
It reads the five role-local telemetry files (`api`, `edge`, `postgres`,
`redis`, `generator`), `run/send.done`, `manifest.json`, optional raw
accounting, optional `analysis/summary.json` and optional
`<run-dir>/probes/*.jsonl`. It never contacts a service and never marks a
trial accepted.

```bash
python3 -B docs/experiments/f3.2/analysis/analyze_telemetry.py \
  --run-dir <run-dir> \
  --out <run-dir>/analysis \
  [--summary <run-dir>/analysis/summary.json] \
  [--architecture A2|A3] \
  [--strict-redis-cap]
```

`--architecture` defaults to `manifest.architecture`. A CLI value that
conflicts with the manifest is an input error. `--summary` defaults to
`<out>/summary.json` when that file exists; otherwise the analyzer derives
basic counts from the manifest, `run/send.done`, `raw/writes.jsonl`,
`raw/canonical.jsonl` and `raw/recipients.jsonl`.

### Clock contract

The five files belong to five monotonic clock domains. The analyzer:

- maps the generator's scheduled `start_ns`, `warmup_end_ns`, `measure_end_ns`
  and `drain_cutoff_ns` into generator wall time using that generator file's
  own `wall_mono_offset_start_ns`/`wall_mono_offset_end_ns` brackets;
- reports the generator's `wall - mono` drift and flags an NTP step when the
  drift exceeds 5 ms;
- computes `delta_r = U_generator + U_role + generator_offset_drift` for each
  role and excludes samples inside the boundary bands from interior rates;
- computes every counter rate from one role's own `t_mono_start_ns` pair;
- falls back explicitly to the closest bracketing samples
  (`window_mode: "fallback_bracket"`) for very short runs, and records
  `window_mode: "unavailable"` when a role file does not cover both edges;
- uses the quiescent first-to-last sample envelope for exact integer
  conservation in Gate 5.

A missing role file or a missing generator file is reported as incomplete
evidence, not as a crash. Malformed JSONL is a hard input error (exit `2`).

### Outputs

- `telemetry_summary.json` — windows, alignment, per-role host/container
  resources, API/worker/ingress/edge/PostgreSQL/Redis extraction, probes and
  provenance.
- `telemetry_checks.json` — `files_present`, `run_id_integrity`,
  `collector_health`, `coverage`, `redis_cap`, `resource_hygiene` and `probes`.
  Overall status is `pass`, `fail` or `incomplete`.
- `gate5_reconciliation.json` — six conservation checks parameterized by
  architecture:
  1. `writes_to_outbox` (`send.done.sent`, canonical count and
     `outbox_published_total`; end backlog zero),
  2. `active_subscriptions` (Redis `PUBSUB NUMSUB`, edge subscriptions and
     per-room counts),
  3. `publish_subscriber_sum` (`outbox_delivered_subscribers_total` against
     `writes x readers` for A2 or one frame per write for A3, exact when there
     are no publish retries),
  4. `broker_frames_received` (edge frames equal delivered subscribers),
  5. `ws_hints_written` (`hints_sent_total` against per-recipient deliveries
     when no slow-consumer or revocation closes occurred),
  6. `recipient_bodies_applied` (verified bodies equal per-recipient
     deliveries).
  Each check records `pass`/`fail`/`unavailable`, expected, observed and delta.
- `figures/latency-waterfall.svg` — independent stage durations for schedule
  lag, sender ACK, API `send`, outbox claim/publish/mark, edge revalidation and
  hint write, client `scheduled -> hint`, API `history` and the headline
  `scheduled -> applied`. Percentiles are never subtracted.
- `figures/role-utilization.svg` — aligned CPU% panels for api, worker,
  ingress, edge, postgres, redis and generator, with `+-delta_r` uncertainty
  bands, a one-vCPU reference line and DB-pool `in_use`/`wait` overlays.
- `figures/fanout-conservation.svg` — the stage flow from writes to verified
  bodies with Gate 5 badges.

All three SVGs carry `run_id`, cell, rep, seed, git SHA and architecture in
their footer and are byte-deterministic for unchanged inputs. The analyzer
never pools recipients across trials.

When `telemetry_summary.json` and `telemetry_checks.json` exist next to a
trial's `summary.json`, `aggregate_trials.py` adds a compact `telemetry` block
to `cell.json`, extra columns to `trials.csv` and a "Companion telemetry"
table to `cell.md`. Older trials without those artifacts remain valid; the
block is simply absent.

## Exit codes

`analyze.py`:

- `0`: the input is structurally valid; missing/duplicate/extra records and
  failures are reported as experimental results.
- `2`: a required file is missing/malformed, a record violates the minimum
  schema, or the manifest violates the frozen F3.2 schema.

`analyze_telemetry.py`:

- `0`: the telemetry artifacts were written (checks may still fail or be
  incomplete).
- `2`: a required file/argument is missing or incoherent, or a JSONL record is
  malformed.

`aggregate_trials.py`:

- `0`: a cell artifact was written (whether or not it is accepted).
- `1`: `--require-approved` was used and the cell is not accepted.
- `2`: the input set cannot form a coherent cell (mixed cells, bad manifest,
  missing trial artifacts, invalid JSON).

## Hand-computable fixture

Two synthetic rooms, four offered writes, one seed:

| item | value |
| --- | --- |
| Rooms (manifest order) | A readers `human:r1,r2`; B reader `human:r3` |
| Seed / room count | `0` / `2` |
| Routing (`offer_index`) | 1→A, 2→B, 3→A, 4→B |
| Phase | offers 1–2 warmup; offers 3–4 measure |
| Canonical messages | A1, B1, A2, B2; identity/digest/size all match ACKs |
| Measure recipient latencies | r1/A2 150 ms; r2/A2 250 ms; r3/B2 800 ms |
| Measure cohort | 3 expected; 2 applied before `measure_end`; 3 by `drain_cutoff` |
| Headline p50 / p95 / p99 | 250 / 800 / 800 ms |
| In-window p50 / p99 | 150 / 250 ms |
| Per-message all-reader | 2 messages; p50 250 ms; p99 800 ms; underpowered exploratory |
| Distinct bodies | 4/4 offered; 2/2 measure offers |
| Qualification | `candidate`; **not accepted** without approval |

The fixture includes a hint-triggered fetch, a recovery-triggered fetch, a
completion that arrives after `measure_end` but before the drain cutoff, and a
reader-specific room membership. It is small enough to check by hand.

## What the analyzer reports

Summary blocks:

- `counts`: offers, sent/failed/skipped, distinct bodies, canonical messages,
  expected/verified recipients, in-window/through-drain cohorts, missing,
  duplicate, extra, identity/body mismatches, fetch coverage, reader failures.
- `schedule`: the independent offer-count sanity check against the frozen
  arrival model (exact for `fixed`, six-sigma band for `poisson`).
- `rates`: offer/sent/distinct-body rates and delivery rates, each with explicit
  `numerator`, `denominator`, `value` and `defined`. `distinct_bodies` means
  distinct accepted canonical message IDs (one accepted body per message), not
  distinct payload byte patterns.
- `latency.measure_through_drain`: headline per-recipient percentiles, cohort,
  coverage, underpowered flag and small-tail description.
- `latency.measure_in_window`: secondary subset applied before `measure_end`.
- `latency.all_through_drain`, `warmup_through_drain`,
  `actual_to_body_measure_through_drain`, `by_room`, `by_trigger`, `by_phase`,
  `by_payload`: descriptive diagnostics.
- `per_message`: exploratory all-reader maximum latency per measure message.
- `flags`: all accounting holes and failure items.
- `checks` / `qualification_status`: compact view; full detail is in
  `analysis/qualification.json`.
- `evidence`: paths, presence, record counts and SHA-256 for each input.

CSV/SVG outputs:

- `recipients.csv`, `writes.csv`, `percentiles.csv`, `rates.csv`, `evidence.csv`
- `flags.json`, `summary.json`, `qualification.json`
- `figures/latency-cdf.svg` for the measure cohort through drain

The CDF title and footer carry the run ID, seed, git SHA, manifest SHA and the
qualification status. No figure is treated as accepted merely because it exists.

## Interpretation rules

- The headline is per-recipient, measure cohort through drain. A warmup
  completion, an apply-in-window subset, or a sender ACK is not the headline.
- `measure_in_window` and `all_apply_in_window` are different denominators.
  Read the numerator and denominator, not just the percentage.
- Percentiles are nearest-rank. When `p99 == max` or the upper tail has fewer
  than five observations, the tail block says `small_tail: true`.
- Per-message all-reader metrics are exploratory; they are not a substitute for
  the per-recipient p99.
- Recipients are never pooled across trials. Each trial keeps its own p50/p95/p99;
  the cell reports descriptive median/min/max across trials.
- Invalid, rejected, incomplete and unapproved trials remain visible in the
  table and figure. Do not delete a failed trial to make a cell green.
- A `candidate` qualification is not acceptance. See
  [`qualification.md`](qualification.md).
- The drain window is anchored at the scheduled `measure_end_ns`
  (`drain_cutoff_ns = measure_end_ns + drain_seconds`). A final HTTP ACK may
  finish after `measure_end_ns`; that moves `actual_end_ns` only and is not a
  window mismatch. Pre-harness fixtures that encoded the cutoff from
  `actual_end_ns` are still read through an explicit legacy anchor.
- `by_trigger` counts the recorded recipient trigger. A body applied by a
  fetch that targeted another sequence is a `recovery` with no `hint_ns`, and
  its covering fetch may still be a `hint` for the other sequence.

## Tests

Run the focused suite directly:

```bash
python3 -B docs/experiments/f3.2/analysis/test_analysis.py
```

Or through discovery:

```bash
python3 -m unittest discover -s docs/experiments/f3.2/analysis -p 'test_*.py' -v
```

The telemetry suite runs the same way:

```bash
python3 -B docs/experiments/f3.2/analysis/test_telemetry_analysis.py -v
```

Compile check:

```bash
python3 -m py_compile \
  docs/experiments/f3.2/analysis/analyze.py \
  docs/experiments/f3.2/analysis/analyze_telemetry.py \
  docs/experiments/f3.2/analysis/aggregate_trials.py \
  docs/experiments/f3.2/analysis/test_analysis.py \
  docs/experiments/f3.2/analysis/test_telemetry_analysis.py
```

The suite covers:

- the hand-computable two-room fixture and exact percentiles/denominators;
- routing formula and wrong-room writes;
- offer index gaps/duplicates and `send.done` counter mismatch;
- missing, duplicate and extra recipients;
- wrong message identity and wrong body;
- canonical missing, unacked, extra, duplicate, body mismatch and sequence/last-seq
  mismatch;
- arrival after drain;
- missing fetch coverage, wrong fetch count and applied-outside-fetch;
- read fail-closed (completion and fetch after a reader terminal failure);
- measure skips, underpowering, functional/pilot ineligibility and missing
  accepted-candidate evidence;
- malformed JSON, invalid trigger, missing `room_id`, and CLI exit codes;
- approval missing/invalid/tampered, one-of-two approvals, pilot with approval,
  and the no-pooling trial-level aggregation rule.

The telemetry suite additionally covers:

- five-host wall/monotonic alignment with non-zero sync uncertainty, boundary
  sample exclusion, fallback brackets and exact outer integer conservation;
- generator NTP-step detection above 5 ms;
- Redis 1-vCPU / 2-GiB cap pass, mismatch (strict and non-strict) and absence;
- Gate 5 for A2 (2 publishes, 3 subscribers, 6 frames, 6 hints, 6 bodies) and
  A3 (2 publishes, 1 subscription, 2 frames, 6 hints, 6 bodies), plus negative
  shortfalls;
- missing role/generator files, wrong run IDs, collector stop errors/overruns
  and summary run-ID mismatch;
- histogram quantiles with exact sum/count mean, allocation-normalized
  container CPU and PostgreSQL/Redis extraction;
- byte-deterministic, XML-valid SVGs with provenance stamps.

`make check` was not modified because this task owns only
`docs/experiments/f3.2/analysis/**`; the owner should wire the focused suite into
the repository gate after review.

## Harness alignment checklist

The full schema is in [`record-schema.md`](record-schema.md). Minimum changes
needed from the F3.1 harness:

1. Public manifest `schema_version: 2`, `rooms[].room_id`, `cell` C/D,
   `run_kind` functional/pilot/accepted_candidate.
2. `send.done` field `drain_cutoff_ns` (not `drain_end_ns`), plus
   `last_seq_by_room` and the four global counters.
3. `write.offer_index` (1-based aggregate) and the seeded room routing rule.
4. `recipient.message_id`, `body_sha256`, `body_bytes`, `room_id`, `trigger`.
5. `fetch.trigger` and `applied_through` (one record per HTTP request).
6. `raw/canonical.jsonl` after drain, with `client_key` when available and
   `sender` when the manifest room declares one.
7. Reader failure events with `detail.reader`; no post-failure completions.
8. `raw/client-resources.jsonl` with `event=rusage` and the five resource fields.
9. `run/readers.ready.expected` equal to the number of room-reader memberships.

If the harness uses a different `fetch_count` definition, update the analyzer
contract rather than silently changing the denominator.

## Remaining issues and non-claims

- **No F3.2 measurement exists yet.** This is analysis implementation and a
  hand-computable fixture, not an observed trial. The fixture's
  `run_kind: accepted_candidate` exists to test the contract; it is not a
  baseline and has no approval.
- **The schema is a proposal.** The Go harness is unchanged in this commit; the
  names above are what the harness author asked to align.
- **No live services, secrets, deploy, push or delegation** were used.
- **No CPU/headroom policy.** The analyzer reports generator lag and
  `client-resources` maxima, but does not import F3.1's CPU/cpuset headroom
  policy. F3.2 acceptance criteria may need a separate, frozen headroom contract.
- **`readers.ready.expected` is a membership count.** If the harness starts one
  socket per unique reader rather than one per room-reader membership, the
  admission check must be revised for multi-room readers.
- **`fetch_count` is the number of fetch attempts targeting that sequence**,
  plus one when the applying request targeted a different sequence. The Go
  harness counts attempts, so a retry raises the declared count while
  coverage stays single. The analyzer compares against attempts.
- **Per-message p99 is exploratory.** It is computed and marked, but the
  headline relies on per-recipient power.
- **Cell meanings C/D are not defined here.** They are reserved for the owner's
  frozen F3.2 manifests.
- **Makefile integration is pending.** The focused suite is not in `make check`
  until the owner authorizes a change outside this directory.
- **Owner approval is deliberately absent.** No `approval.json` is generated by
  the analyzer, and no cell can become accepted without one.

**Read next:** [`record-schema.md`](record-schema.md) ·
[`qualification.md`](qualification.md).
