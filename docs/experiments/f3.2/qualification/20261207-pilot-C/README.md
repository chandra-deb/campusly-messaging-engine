# F3.2 pilot window, cell C — failed before 50/5

**Outcome: the deployment proof passed, the mandatory pilot smoke did not.**
No 50/5 cell was run. This is a preserved failed attempt, not a measurement.

## Window

A 4500-second Freestyle window on 2026-12-07 from 03:43:48 to 04:55:28 UTC
(4300 s observed; 12 vCPU and 24 GiB, about 14.33 vCPU-hours and
28.67 GiB-hours). Teardown returned the inventory to zero VMs, VPCs and TLS
rules.

The split-role stack deployed with the same engine image ID on both engine
hosts, a migration that exited 0 before the API started, healthy PostgreSQL
and Redis, and a proxy readiness answer of 200 through the managed route.
That is a deployment proof. It is not a capacity result.

## What ran

1. One functional re-proof: four readers, one room, 14 offered writes,
   14 accepted writes, 14 canonical rows, 56 recipient deliveries, 56 fetch
   attempts, zero failures, audit complete, and five non-empty role telemetry
   files. The run is sealed and its checksums verify.
2. One pilot-kind smoke plan (8 readers, 10 s warmup / 5 s measure / 5 s
   drain, 5 offers/s), attempted twice.
   - Attempt 1 completed 75 offers and 600 recipient deliveries, but its
     telemetry files were stale copies from the functional run. It is
     invalid as evidence.
   - Attempt 2 completed 75 offers and 600 recipient deliveries with four
     current telemetry files, but the generator collector was never
     collected. The driver was killed after the run itself completed, when
     the provider control plane stalled and a direct probe also hung.
3. No 50/5 C or D cell. The addendum's stop condition applies: the pilot
   smoke failed, so the window was closed instead of spending quota on
   plumbing.

## What the analysis showed

Both pilot smoke runs had zero missing coverage, zero identity mismatches
and zero body mismatches. Each had 200 measure-cohort recipient rows
through the drain cutoff; attempt 1 had 197 inside the measure window and
attempt 2 had 200. Fetch coverage was complete.

The analysis still returned `rejected` for both attempts:

- Attempt 1 was produced by the pre-fix client: the fetch interval ended
  before the body was applied, and `actual_end_ns` was the last send rather
  than the measure boundary.
- Attempt 2 was produced after the first timing fix but before the final
  two fixes: the `measure_end` event carried the old actual-end value, and
  bodies applied by another sequence's hint were labelled `hint` without a
  hint timestamp.

Those three defects are fixed in commits `88ebef1` and `61d09ec` and the
full `make check` suite passes. They were not re-run against a live window.
A future pilot must re-run the smoke before any 50/5 cell.

## Defects found and fixed during the window

- The scratch ingress image contained a dynamically linked proxy binary and
  could not exec. The build now uses `CGO_ENABLED=0` (`18195a5`).
- The proxy admin listener bound container loopback, so the published host
  port could not reach it. It now binds the ingress container's private
  compose address while the host publishes 127.0.0.1 only (`5665c5d`).
- The generator host never received the telemetry tool (`c7f702e`).
- Telemetry files were not scoped to a run and could be copied stale
  (`4706332`).
- The client fetch interval, measure-end value and piggybacked-hint
  attribution disagreed with the analysis contract (`88ebef1`, `61d09ec`).

## What this does not show

No throughput, latency, capacity or A2 operating-profile claim follows from
any number here. The pilot smoke is small by design. The 50/5 cells that
would create the intended C/D comparison were never started.

## Artifact map

- `functional/` — sealed functional re-proof with five telemetry files.
- `functional-attempt-1/` — earlier functional run whose generator telemetry
  was missing; preserved.
- `pilot-smoke-attempt-1/` — sealed but stale telemetry; preserved.
- `pilot-smoke-attempt-2/` — sealed run, four current telemetry files,
  generator telemetry missing; preserved.
- `analysis/` — analyzer output for the functional run and both pilot
  attempts.
- `deploy.json`, `route.json`, `reset-before-smoke*.json`,
  `functional-trial.json`, `pilot-smoke-attempt-1.json`, `inventory-*.json`,
  `teardown.json` — driver records.
- `summary.json` — machine-readable window summary.
- `checksums.sha256` — every file below this directory, excluding the
  checksum file itself.
