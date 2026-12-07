# F3.2 owner-accepted distributed A2 baseline (2026-12-07)

**Status: OWNER-ACCEPTED on 7 December 2026 (`2026-12-07T13:43:07Z`).** All 10/10 `accepted_candidate` baseline trials (`5` Cell C + `5` Cell D) completed with `qualification_status=candidate`, `eligible_for_owner_approval=true`, `telemetry=pass` (`7/7`, strict Redis `1.0 vCPU / 2 GiB` cap), zero skipped offers, zero missing or mismatched bodies, and zero slow-consumer closes. Owner `approval.json` records (`f3.2-owner-approval/v1`, binding exact `qualification_sha256` and `criteria_sha256`) are archived under `runs/<slug>/approval.json`, and `aggregate_trials.py --require-approved` exits `0` with `accepted: true` (`5/5` eligible) in both `cells/cell-C/acceptance.json` and `cells/cell-D/acceptance.json`. Teach-back, F6 coursework assembly, submission, publication, push, and F4/F5 remain separate.

## Frozen specification and provenance

- **Frozen owner-approved manifest:** [`../manifest.json`](../manifest.json) (Option A: `200 readers × 5 sends/s`, `30 s` warmup / `120 s` measure / `10 s` drain, `128 B` bodies, fixed arrivals; Option A: stock Go DB pools `api 16/4`, `edge 12/4`, `worker 4/2`; 5 balanced randomized paired C/D blocks, seeds `3001..3005`; Redis capped at `1.0 vCPU / 2 GiB`).
- **Execution revision:** `bfd1ea3239fc6622857190c890fd0010e1f39550` (engine Go source identical to `1cc06b055c52f6d0ff425072b1e5c9b425571ea9`; telemetry analyzer hardened at `f012e7917f0de6bd2805ff722a0fa04a78b8c3fc`).
- **Pinned binaries/images (identical across all three windows):**
  - Engine image on both `api` and `edge`: `sha256:c8feee66b464fc196a99777bd0e2a9d9fe1d782cb4323c4be41b57b839fed8da`
  - Linux `f3load` generator binary SHA-256: `0f9f8e619bcc5703b0fd6046466d288499cdf0a46fb9af49756ef18092897a1c`
  - PostgreSQL: `postgres:15-alpine@sha256:5fe8ca7fc662071188c30271cb870d1ce9a6ec4578c934b064697ae77a9241e1` (`pg_stat_statements=on`, `track_io_timing=on`)
  - Redis: `redis:alpine@sha256:2afba59292f25f5d1af200496db41bea2c6c816b059f57ae74703a50a03a27d0` (`cpus: "1.0"`, `mem_limit: 2g`, `memswap_limit: 2g`)
- **Complete sealed raw archive:** `.local/f3.2/archives/f3.2-baseline-20261207.tar.gz` (`56,004,407` bytes, SHA-256 `62ada890ac7b652d5daa90a7abbe2a6c6f6756b91b6ffc061093ad27a9776810`) preserves all **13** sealed runs (`272` checksum-verified files: the 10 valid baseline runs plus all 3 preserved prior attempts) and all window driver transcripts.

## Windows, preserved interruptions, and quota

| Window | UTC span | Duration | Quota (12 vCPU / 24 GiB) | Managed route | Outcome | Post-window inventory |
| --- | --- | ---: | ---: | --- | --- | --- |
| `win1` | `2026-12-07T10:19:34Z`–`11:11:15Z` | `3,101 s` | `10.337 vCPU-h` / `20.673 GiB-h` | `f32-232707648221.style.dev` | 8/10 valid (`C-r0`, `D-r1`, `C-r1`, `D-r2`, `C-r3`, `D-r3`, `C-r4`, `D-r4`); `D-r0` failed workstation `prepare` (`URLError`, zero load); `C-r2` finished `trial_exit=0` (`120,000/120,000` bodies) but hit controller `stop_observers` `URLError` on `postgres` (`sample_stop` missing, `telemetry=fail 5/7`) | `{"tls": 0, "vms": 0, "vpcs": 0}` |
| `win2` | `2026-12-07T11:14:48Z`–`11:23:46Z` | `538 s` | `1.793 vCPU-h` / `3.587 GiB-h` | `f32-d13d335312e8.style.dev` | `D-r0-s3001` valid (`candidate`, `telemetry=pass 7/7`, `gate5=pass`); `C-r2` attempt hit workstation `prepare` `URLError` (zero load) | `{"tls": 0, "vms": 0, "vpcs": 0}` |
| `win3` | `2026-12-07T11:25:00Z`–`11:32:23Z` | `443 s` | `1.477 vCPU-h` / `2.953 GiB-h` | `f32-c8922f6f1b64.style.dev` | `C-r2-s3003` valid (`candidate`, `telemetry=pass 7/7`, `gate5=pass`) | `{"tls": 0, "vms": 0, "vpcs": 0}` |
| **Total** | — | **`4,082 s`** | **`13.607 vCPU-h`** / **`27.213 GiB-h`** | — | **10/10 valid candidate trials** (~`43.4 / 200 vCPU-h` cumulative F3.2) | **`0 / 0 / 0`** |

No passing trial was ever re-run, and no failed or interrupted attempt was dropped: all three prior attempts (`win1-D-r0-s3001-prep-fail`, `win1-C-r2-s3003-telemetry-stop-fail`, and `win2-C-r2-s3003-prep-fail`) are preserved in `preserved-attempts/` and in the raw tarball, with sensitivity checks reported below.

## Trial-level results (10 valid baseline runs + preserved `win1 C-r2`)

Every trial executed a full database and Redis reset (`cluster.py reset`) before preparation. Latency is scheduled-send to contiguous canonical body applied (`measure_through_drain`, nearest-rank per trial) on the single Linux generator monotonic clock.

| Trial | Win | Seed | Bodies (`through_drain`) | p50 / p95 / p99 (ms) | Gen lag p99 (ms) | PG / API / Edge / Redis / Gen CPU% | Pool wait s/s (API / Edge) | Idle closed/s (API / Edge) | API hist / Edge reval mean (ms) | PG SQL exec (s) | Ingress probe http p50 / max (ms) | Telemetry | Gate 5 |
| --- | --- | ---: | ---: | --- | ---: | --- | --- | --- | --- | ---: | --- | --- | --- |
| `C-r0-s3001` | `win1` | 3001 | 120,000/120,000 | 228.2 / 379.1 / 448.8 | 23.28 | 50.2 / 20.4 / 19.8 / 5.2 / 14.3 | 21.61 / 39.10 | 46.5 / 29.7 | 39.0 / 43.2 | 19.50 | 2.71 / 151.24 | **pass (7/7)** | note¹ |
| `C-r1-s3002` | `win1` | 3002 | 120,000/120,000 | 225.3 / 374.4 / 534.1 | 19.67 | 46.0 / 19.2 / 19.6 / 5.3 / 14.8 | 20.62 / 37.49 | 45.9 / 29.6 | 37.2 / 41.4 | 17.62 | 2.68 / 82.99 | **pass (7/7)** | **pass** |
| `C-r2-s3003` | `win3` | 3003 | 120,000/120,000 | 270.9 / 465.3 / 583.7 | 18.63 | 54.9 / 24.7 / 19.2 / 6.1 / 13.8 | 32.88 / 39.80 | 44.4 / 29.2 | 59.7 / 44.2 | 22.09 | 3.17 / 114.00 | **pass (7/7)** | **pass** |
| `C-r3-s3004` | `win1` | 3004 | 120,000/120,000 | 243.6 / 388.0 / 464.0 | 19.74 | 52.4 / 21.6 / 19.0 / 5.2 / 15.9 | 27.09 / 38.16 | 46.0 / 29.6 | 48.3 / 42.3 | 21.68 | 2.66 / 73.76 | **pass (7/7)** | note¹ |
| `C-r4-s3005` | `win1` | 3005 | 120,000/120,000 | 230.7 / 400.9 / 507.9 | 18.10 | 51.2 / 21.4 / 19.5 / 5.0 / 13.8 | 25.18 / 39.93 | 45.9 / 29.5 | 46.2 / 44.4 | 21.32 | 2.34 / 202.34 | **pass (7/7)** | **pass** |
| `D-r0-s3001` | `win2` | 3001 | 15,000/15,000 | 197.3 / 329.1 / 365.0 | 1.27 | 26.0 / 8.4 / 5.8 / 2.8 / 5.5 | 0.30 / 0.49 | 35.2 / 30.1 | 18.5 / 14.0 | 5.68 | 2.33 / 107.77 | **pass (7/7)** | **pass** |
| `D-r1-s3002` | `win1` | 3002 | 15,000/15,000 | 191.1 / 325.0 / 353.8 | 23.57 | 25.6 / 7.7 / 7.1 / 2.2 / 3.8 | 0.29 / 0.75 | 32.4 / 30.2 | 16.6 / 16.5 | 5.35 | 2.55 / 68.69 | **pass (7/7)** | **pass** |
| `D-r2-s3003` | `win1` | 3003 | 15,000/15,000 | 189.8 / 330.6 / 359.6 | 20.22 | 26.2 / 8.1 / 6.6 / 2.4 / 4.0 | 0.33 / 0.69 | 33.4 / 29.9 | 18.1 / 15.3 | 5.50 | 2.16 / 96.77 | **pass (7/7)** | **pass** |
| `D-r3-s3004` | `win1` | 3004 | 15,000/15,000 | 196.9 / 329.6 / 360.6 | 18.16 | 27.5 / 7.7 / 6.0 / 2.2 / 3.8 | 0.33 / 0.64 | 33.0 / 30.3 | 18.5 / 15.4 | 5.90 | 2.06 / 99.76 | **pass (7/7)** | **pass** |
| `D-r4-s3005` | `win1` | 3005 | 15,000/15,000 | 196.7 / 330.7 / 404.9 | 21.65 | 26.8 / 7.1 / 6.4 / 2.2 / 4.0 | 0.29 / 0.66 | 31.7 / 30.0 | 17.3 / 15.9 | 5.87 | 1.95 / 68.74 | **pass (7/7)** | **pass** |
| *`win1 C-r2`*² | `win1` | 3003 | 120,000/120,000 | 237.5 / 405.9 / 519.7 | 21.59 | 54.0 / 21.2 / 21.2 / 5.0 / 13.9 | 25.88 / 40.83 | 46.5 / 29.6 | 47.6 / 45.3 | 22.89 | 2.56 / 95.52 | fail (5/7)² | note¹ |

¹ Eight of the ten baseline trials (`5/5` Cell D and `3/5` Cell C) matched all six Gate 5 conservation counts to the exact integer (`150,000/150,000` in Cell C; `18,750/18,750` in Cell D). On `C-r0` (`publish_subscriber_sum = 149,999`, `broker_frames_received = 149,999`, `ws_hints_written = 149,908`; `750/750` outbox publishes complete) and `C-r3` (`publish_subscriber_sum = 149,975`, `broker_frames_received = 149,974`, `ws_hints_written = 149,880`; `750/750` outbox publishes complete), raw `recipients.jsonl` and `internal/f3/read.go` show that all `200/200` readers applied the final `seq=750` body via `trigger="recovery"` (triggered on `senderDone` / piggyback history fetch) and cleanly closed their WebSockets before the worker published `seq=750` (`1` reader unsubscribed early on `C-r0`, `25` on `C-r3`) and/or before the edge finished writing the final hint frame — a clean-shutdown shortfall of `≤0.08%` (`0.061%` on `C-r0`, `0.080%` on `C-r3`) while `100.00%` (`120,000/120,000` measure bodies and `150,000/150,000` total trial bodies) were independently verified applied.

² Preserved Window 1 attempt `f3.2-cluster-ac-C-r2-s3003-20261207T104601Z` finished with `trial_exit=0` and `qualification_status=candidate`, but `stop_observers` hit a transient `URLError` on `postgres`, leaving `postgres.jsonl` without its terminal `sample_stop` record (`telemetry=fail 5/7`). It is preserved intact and evaluated in the sensitivity check below.

## Cell summaries, paired C − D deltas, and sensitivity

Recipients are never pooled across trials; every cell statistic summarizes the five independent per-trial nearest-rank percentiles (`n = 5`).

- **Cell C (`200×5`, 1 hot room, `600,000/600,000` measure bodies):**
  - p50: median **`230.7 ms`** (range `225.3–270.9`, IQR `15.4`, mean `239.7`)
  - p95: median **`388.0 ms`** (range `374.4–465.3`, IQR `21.8`, mean `401.6`)
  - p99: median **`507.9 ms`** (range `448.8–583.7`, IQR `70.1`, mean `507.7`)
- **Cell D (`200×5`, 8 balanced rooms, `75,000/75,000` measure bodies):**
  - p50: median **`196.7 ms`** (range `189.8–197.3`, IQR `5.8`, mean `194.3`)
  - p95: median **`329.6 ms`** (range `325.0–330.7`, IQR `1.5`, mean `329.0`)
  - p99: median **`360.6 ms`** (range `353.8–404.9`, IQR `5.4`, mean `368.8`)
- **Paired `C − D` deltas across all 5 blocks (`5/5` blocks have `C > D` at p50, p95, and p99):**
  - Δp50: median **`+34.2 ms`** (range `+30.9` to `+81.0`, mean `+45.4`)
  - Δp95: median **`+58.4 ms`** (range `+49.5` to `+134.7`, mean `+72.6`)
  - Δp99: median **`+103.4 ms`** (range `+83.8` to `+224.0`, mean `+138.9`)
- **Sensitivity checks (confirming invariance across window boundaries and preserved attempts):**
  - **Strictly same-window blocks only (Blocks 1, 3, 4; `n = 3`):** median Δp50 **`+34.2 ms`**, median Δp95 **`+58.4 ms`**, median Δp99 **`+103.4 ms`** (mean `+38.3 / +59.4 / +128.9 ms`).
  - **Substituting preserved `win1 C-r2` (`237.5 / 405.9 / 519.7 ms`) for `win3 C-r2` (`270.9 / 465.3 / 583.7 ms`):** Cell C medians remain **`230.7 / 388.0 / 507.9 ms`** (mean `233.0 / 389.7 / 494.9 ms`) and paired `C − D` medians remain **`+34.2 / +58.4 / +103.4 ms`** (mean `+38.7 / +60.7 / +126.1 ms`).

## Bottleneck mechanism confirmed across all 10 trials

1. **Redis (strictly capped at `1.0 vCPU / 2 GiB`) has massive headroom:** `5.0%–6.1%` CPU in Cell C (`2.2%–2.8%` in Cell D), `1.42–1.44 MiB` peak heap (`12.88–13.00 MiB` RSS), `320.0–321.1 KiB/s` outbound network in Cell C (`45.7–45.8 KiB/s` in Cell D; binary `1024 B/s`, matching `summary.json` `net_output_kbps`); worker `publish` mean `0.75–1.16 ms` and edge `hint_write` mean `0.051–0.054 ms` (`p99 = 0.496 ms`).
2. **PostgreSQL SQL execution is sub-millisecond:** across the 117 s interior window in Cell C, top `pg_stat_statements` queries sum to `17.6–22.1 s` total execution time (`3.8%–4.7%` of 4 vCPUs; cache hit `0.999976–0.999978`; zero deadlocks), with edge per-hint revalidation averaging **`0.036–0.054 ms`** (`~117k` calls) and API history averaging **`0.111–0.150 ms`** (`~82k–85k` calls).
3. **Stock Go `database/sql` `MaxIdleConns=4` churn + `MaxOpenConns` queueing dominates latency and PostgreSQL kernel CPU:** in both layouts, `MaxIdleConns=4` forces `~62–76` idle connection closes and PostgreSQL backend forks per second (`api` `44–47/s` + `edge` `29–30/s` in Cell C; `api` `32–35/s` + `edge` `30/s` in Cell D), driving PostgreSQL kernel `system` CPU (`25.3%–28.4%` in C; `16.8%–17.9%` in D) consistently above `user` CPU (`18.1%–19.6%` in C; `9.2%–9.9%` in D). Under Cell C's 8× fanout, `api` (`16/4`) accumulates `20.6–32.9 s/s` of pool wait and `edge` (`12/4`) accumulates `37.5–39.9 s/s`, inflating handler means to `37.2–59.7 ms` (API history) and `41.4–44.4 ms` (Edge revalidation) — roughly `300×–1,000×` above raw SQL time.

## Artifact map

- `windows/{win1,win2,win3}/` — driver records (`inventory-*`, `create.json`, `deploy.json`, `route.json`, `reset-*`, `trial-*`, `teardown.json`, `runner-summary.json`).
- `runs/<slug>/` — per-run `manifest.json`, `plan.json`, `checksums.sha256`, `run/*`, and `logs/f3load.log` for all 10 valid baseline runs.
- `analysis/<slug>/` — compact client and telemetry analyses plus deterministic SVGs (`latency-waterfall.svg`, `role-utilization.svg`, `fanout-conservation.svg`) for all 10 valid baseline runs.
- `preserved-attempts/` — complete metadata and analyses for the 3 interrupted prior attempts.
- `cells/cell-C/` and `cells/cell-D/` — `aggregate_trials.py` outputs (`cell.json`, `cell.csv`, `cell.md`, `cell.svg`, `acceptance.json`).
- `summary.json` — machine-readable summary of all 10 baseline trials, paired deltas, sensitivities, telemetry, and quota.
- `checksums.sha256` — SHA-256 checksums for every file in this archive directory.
