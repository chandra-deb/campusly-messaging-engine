# F3.2 qualification and owner-approval contract

Status: **PROPOSED / IMPLEMENTED IN ANALYSIS ONLY.** This contract exists to
stop an otherwise-correct run from being presented as an accepted F3.2 trial
merely because the JSONL parses, the joins pass, or a summary exists. Analysis
can prove a trial is a **candidate**; only a separate owner approval can accept
it, and only the cell aggregator combines the two.

## Artifacts

| Artifact | Author | Purpose |
| --- | --- | --- |
| `analysis/summary.json` | `analyze.py` | Metrics, flags, evidence, per-trial descriptive results. |
| `analysis/flags.json` | `analyze.py` | Every accounting hole and failure item. |
| `analysis/qualification.json` | `analyze.py` | Deterministic criteria/checks/status artifact. |
| `run_dir/approval.json` | Owner only | Acceptance decision bound to the qualification and criteria hashes. |
| `cell.json`, `acceptance.json` | `aggregate_trials.py` | Per-trial description and cell-level acceptance. |

`analyze.py` never writes `approval.json`, never sets `accepted: true`, and never
turns a `candidate` into an accepted baseline. The qualification artifact has no
approval field, so re-running the analysis does not create a circular hash.

`qualification.json` has this shape (abridged):

```json
{
  "contract": "f3.2-qualification/v1",
  "analysis_version": "f3.2-analysis-v1",
  "analysis_script_sha256": "...",
  "run_id": "f3.2-c-001",
  "rep": 0,
  "seed": 101,
  "cell": "C",
  "run_kind": "accepted_candidate",
  "git_sha": "...",
  "manifest_sha256": "...",
  "summary_sha256": "...",
  "flags_sha256": "...",
  "criteria": {"min_measure_completions": 10000, "...": "..."},
  "criteria_sha256": "...",
  "windows": {"start_ns": 0, "warmup_end_ns": 0, "measure_end_ns": 0,
              "actual_end_ns": 0, "drain_cutoff_ns": 0},
  "schedule": {"arrival": "poisson", "observed_offers": 2400, "...": "..."},
  "headline": {"offered": 2400, "sent": 2400, "measure_cohort": 48000,
               "measure_in_window": 47000, "measure_through_drain": 48000,
               "p50_ns": 0, "p95_ns": 0, "p99_ns": 0,
               "underpowered": false},
  "checks": {"delivery": {"status": "pass", "by_code": {}, "items": []}},
  "status": "candidate",
  "reasons": ["owner approval required; analysis never grants acceptance"],
  "eligible_for_owner_approval": true,
  "owner_approval_required": true,
  "acceptance_note": "Analysis never marks a trial accepted..."
}
```

## Qualification statuses

| Status | Meaning | Eligible for owner approval? |
| --- | --- | --- |
| `candidate` | All checks pass, the measure cohort is powered, and `run_kind` is `accepted_candidate`. | Yes, but still **not accepted**. |
| `rejected` | At least one hard criterion is violated (lost body, wrong identity, duplicate/extra/missing record, skip, read failure, canonical mismatch, after-drain arrival, etc.). | No. |
| `incomplete` | Required evidence or power is missing; the trial cannot support an acceptance decision yet. | No. |
| `not_eligible` | All technical checks pass, but `run_kind` is `functional` or `pilot`; those are descriptive only. | No. |

Precedence: `rejected` beats `incomplete`; `incomplete` beats `not_eligible`;
`candidate` only when every check passes and `run_kind == accepted_candidate`.

## Criteria

Effective criteria are the defaults below plus optional
`manifest.analysis.criteria` overrides. The effective object and its SHA-256 are
written into `summary.json` and `qualification.json`. An approval references
that SHA, so moving a threshold after approval invalidates the approval.

| Criterion | Default | Meaning |
| --- | --- | --- |
| `percentile_method` | `"nearest-rank"` | Only nearest-rank is implemented. |
| `min_measure_completions` | `analysis.p99_min_completions` | Verified measure-cohort completions required for power. |
| `max_measure_skipped` | `0` | Skipped offers in the measured window. |
| `max_warmup_skipped` | `null` | Warmup skips are recorded but not a default hard failure. |
| `max_http_failed` | `0` | Non-2xx, non-skip writes. |
| `max_run_id_mismatch`, `max_rep_mismatch`, `max_seed_mismatch` | `0` | Record provenance must match the manifest. |
| `max_window_mismatch` | `0` | `send.done`/`run_start` windows disagree with the frozen workload. |
| `max_counter_mismatch` | `0` | `send.done`, events and raw records disagree. |
| `max_last_seq_mismatch`, `max_last_seq_room_missing`, `max_last_seq_room_extra` | `0` | Per-room last sequence disagreement. |
| `max_drain_cutoff_mismatch`, `max_schedule_span_mismatch` | `0` | Drain/window arithmetic. |
| `max_offer_gap`, `max_offer_extra`, `max_offer_duplicate`, `max_offer_order` | `0` | `offer_index` must be exactly `1..N` and ordered by schedule. |
| `max_routing_mismatch` | `0` | Write room must follow the seeded routing rule. |
| `max_phase_mismatch` | `0` | Phase must match the send window. |
| `max_negative_lag`, `max_ack_after_actual_end` | `0` | Generator/ACK clock sanity. |
| `max_unexpected_payload_size` | `0` | Payload size must be in the frozen mix. |
| `max_duplicate_client_key`, `max_duplicate_body`, `max_duplicate_ack` | `0` | Idempotency/identity reuse. |
| `max_canonical_missing`, `max_canonical_unacked`, `max_canonical_extra`, `max_canonical_mismatch`, `max_canonical_duplicate`, `max_canonical_sequence_gap`, `max_canonical_message_id_duplicate`, `max_canonical_sender_mismatch`, `max_canonical_sender_missing`, `max_canonical_client_key_mismatch` | `0` | Canonical/ACK exactness. |
| `max_missing`, `max_duplicate`, `max_extra` | `0` | Expected-recipient set exactness. |
| `max_identity_mismatch`, `max_body_mismatch` | `0` | Returned message ID/digest/size must equal canonical/ACK. |
| `max_after_drain` | `0` | No verified body may arrive after `drain_cutoff_ns`. |
| `max_after_reader_failure` | `0` | Read fail-closed. |
| `max_errors` | `0` | Non-`ok` recipient status. |
| `max_applied_before_scheduled` | `0` | Completion cannot precede the scheduled send. |
| `max_recipient_status_inconsistent` | `0` | Non-`ok` with `applied_ns`, or trigger/hint mismatch. |
| `max_unknown_recipient`, `max_unknown_room`, `max_unknown_reader` | `0` | Records and reader events must refer to manifest rooms/readers. |
| `max_fetch_errors`, `max_fetch_missing`, `max_fetch_mismatch`, `max_fetch_window_mismatch`, `max_fetch_invalid_range` | `0` | Fetch evidence and coverage. |
| `max_reader_failures`, `max_readers_done_failures`, `max_admission_errors`, `max_socket_events`, `max_invalid_hints`, `max_drain_timeouts` | `0` | Read-path failures. |
| `max_fetch_after_reader_failure` | `0` | No fetch after a terminal reader failure. |
| `max_readers_ready_after_start`, `max_readers_after_drain`, `max_readers_done_completed_mismatch` | `0` | Admission/drain accounting. |
| `max_unclassified_failure_event`, `max_runtime_errors` | `0` | Generator/runtime failures and unknown error events. |
| `max_generator_lag_p99_ns` | `null` | Optional generator-lag threshold; not enforced unless set. |
| `require_power` | `true` | Underpowered trials are `incomplete`, never `candidate`. |

Identity, body and fetch-coverage checks are mandatory for an accepted candidate;
they are not optional criteria. A run that lacks those fields is malformed
(exit 2); a run with the fields but a mismatch is rejected.

## Checks

`qualification.json.checks` contains:

| Check | Hard failure examples | Incomplete examples |
| --- | --- | --- |
| `structural` | record `run_id`/`rep`/`seed` mismatch. | — |
| `send_done` | window/counter/last-seq/drain disagreement. | — |
| `offers` | gap/extra/duplicate offer index, routing, phase, skip, HTTP failure, negative lag. | — |
| `canonical` | missing, unacked, extra, identity/body mismatch, duplicate, sequence gap, sender/client-key mismatch. | canonical file missing; canonical message with unknown phase. |
| `delivery` | missing/duplicate/extra recipient, identity/body mismatch, after drain, after reader failure, non-`ok`, applied before scheduled. | recipients file missing; zero expected recipients. |
| `fetch` | fetch error, missing coverage, count mismatch, applied outside request. | fetches file missing. |
| `reader_safety` | reader failure, socket loss, admission error, invalid hint, drain timeout, fetch after failure, runtime error. | required reader evidence missing; unattributed failure. |
| `evidence` | — | required file absent or empty. |
| `power` | — | measure cohort below `min_measure_completions`, or no measure cohort. |
| `generator` | lag p99 above an explicit threshold. | threshold set but no lag samples. |
| `client_resources` | — | required `accepted_candidate` evidence missing/empty. |

Each check carries `status`, `criteria`, `by_code`, counts and a bounded `items`
sample. `analysis/flags.json` keeps the complete item lists.

## Required evidence by run kind

| Evidence | functional | pilot | accepted_candidate |
| --- | --- | --- | --- |
| `raw/writes.jsonl`, `run/send.done` | required | required | required |
| `raw/recipients.jsonl`, `raw/fetches.jsonl`, `raw/canonical.jsonl` | required | required | required |
| `raw/generator-events.jsonl` | if present | if present | required |
| `raw/reader-events.jsonl` | if present | if present | required |
| `run/readers.ready`, `run/readers.done` | if present | if present | required |
| `raw/client-resources.jsonl` | optional | optional | required and non-empty |

A missing optional evidence file is reported, but it does not by itself reject a
functional or pilot run. It does prevent an accepted candidate from becoming a
candidate.

## Power and denominators

- The headline is per-recipient `scheduled_ns -> applied_ns` over the **measure
  cohort through drain**: recipients of messages whose phase is `measure`, with
  a verified identity/body, applied at or before `drain_cutoff_ns`.
- `measure_in_window` is the subset applied before `measure_end_ns`. It is a
  secondary rate/summary; the drain cutoff is the completion deadline.
- `all_apply_in_window` counts verified rows from any phase whose application
  time is inside `[warmup_end_ns, measure_end_ns)`. It has a different
  denominator from the measure cohort; both are reported explicitly.
- Percentiles are nearest-rank. `underpowered = count < min_measure_completions`.
- Per-message all-reader values are the slowest verified reader per message and
  are explicitly exploratory (`p99_exploratory: true`). They never replace the
  per-recipient headline.
- Tail blocks report `p99_is_max`, `max_over_p50`, counts above 2x/5x p50, the
  top ten values and `small_tail` so a small sample cannot masquerade as a
  stable p99.

## Owner approval

Approval is a separate file at `run_dir/approval.json`:

```json
{
  "contract": "f3.2-owner-approval/v1",
  "run_id": "f3.2-c-001",
  "decision": "accept",
  "approver": "<owner name or accountable role>",
  "approved_utc": "2026-12-07T12:00:00Z",
  "qualification_sha256": "<sha256 of analysis/qualification.json>",
  "criteria_sha256": "<qualification.criteria_sha256>",
  "notes": "Reviewed exactness, denominators, seeds and the remaining risks."
}
```

Required validation:

1. `contract` is exactly `f3.2-owner-approval/v1`.
2. `run_id` matches.
3. `decision` is `accept` or `reject`.
4. `approver` is non-empty.
5. `approved_utc` is an ISO-8601 UTC timestamp.
6. `qualification_sha256` equals the SHA-256 of the exact
   `analysis/qualification.json` bytes.
7. `criteria_sha256` equals `qualification.criteria_sha256`.
8. `qualification.status == candidate`.

A `reject` decision is retained as `rejected_by_owner` and never becomes
accepted. An approval with the wrong hash, wrong criteria, missing approver, or
a non-candidate qualification is invalid. A functional or pilot run cannot be
accepted even if an approval file exists.

Compute the hash from the trial directory:

```bash
sha256sum analysis/qualification.json
```

Do not hand-edit `qualification.json`. Re-running `analyze.py` after changing
the analysis code, manifest, raw inputs or criteria changes the qualification
hash and invalidates the old approval. That is intentional.

## Cell aggregation

`aggregate_trials.py` loads each run's `manifest.json`, `analysis/summary.json`,
`analysis/qualification.json`, `analysis/flags.json` and optional `approval.json`.

It verifies:

- manifest SHA-256 equals `qualification.manifest_sha256`;
- summary SHA-256 equals `qualification.summary_sha256`;
- flags SHA-256 equals `qualification.flags_sha256`;
- summary/qualification criteria and `criteria_sha256` agree;
- `run_id`, `rep`, `seed`, `cell` and `run_kind` agree across artifacts;
- the cell is a single `C` or `D` (unless a `--cell` assertion is supplied);
- optional `--cell-manifest` run IDs and manifest hashes match exactly.

A trial is `accepted` only when its qualification is `candidate` **and** a
valid `decision: accept` approval is bound to its qualification and criteria.
The cell is accepted only when every `accepted_candidate` trial is accepted and
the eligible trials share one criteria hash, one `git_sha`, one workload
manifest and distinct seeds. `functional` and `pilot` trials are retained but
never block or enter the accepted set; `rejected` and `incomplete` eligible
trials always block.

The cell description never pools recipients across trials:

- each trial contributes one nearest-rank p50/p95/p99;
- the cell reports median/min/max of those per-trial values;
- totals (cohort, completions, offers, distinct bodies) are accounting sums,
  not percentile denominators;
- `pooled_recipients: false` and `inference: "none; descriptive only"` are
  explicit in `cell.json`.

Invalid, unapproved, rejected and ineligible trials remain in `per_trial`,
`trials.csv`, `cell.md` and `cell.svg`. The figure uses `A` (accepted), `U`
(unapproved), `O` (owner-rejected), `R` (analysis-rejected), `I` (incomplete)
and `N` (not eligible), with a red dashed outline for every non-accepted trial.

## What does *not* constitute acceptance

- A green `analyze.py` run, a populated `summary.json`, or
  `qualification.status == candidate`.
- A correct join, complete bodies, or zero flags alone.
- A chat message, a provisional note, or a cell figure.
- Re-running until the numbers look better; invalid trials stay in the record.
- An approval that references an older qualification or different criteria.

Acceptance is the explicit `approval.json` plus the aggregator's
`acceptance.json`. Owner teach-back, academic review, submission and publication
remain separate states, as required by the engineering constitution.
