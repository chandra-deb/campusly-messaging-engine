# F3.2 pilot ladder & Gate 5 window (2026-12-07)

**Outcome: all 13 live Freestyle trials completed with zero skips, zero missing or mismatched bodies, verified Redis 1 vCPU / 2 GiB cap, and exact Gate 5 accounting on both Cell C and Cell D.** These are qualification and capacity-ladder pilots (`not_eligible`), not accepted baseline measurements. No experimental manifest is frozen until the owner approves the proposed parameters.

## Window and quota

- **Window:** `2026-12-07T07:11:32Z` to `2026-12-07T08:05:37Z` (`3,245 s` wall clock; 54 m 05 s).
- **Cluster:** 5 disposable Freestyle guests (`12 vCPU / 24 GiB` total: `api`, `edge`, `redis`, `generator` at 2 vCPU / 4 GiB each; `postgres` at 4 vCPU / 8 GiB; Redis container capped at `1.0 vCPU / 2 GiB` with `memswap_limit=2g`).
- **Quota:** `10.82 vCPU-hours` / `21.63 GiB-hours` for this window (~`29.8 vCPU-hours` / `59.8 GiB-hours` cumulative across all F3.2 windows out of the 200 vCPU-h / 400 GiB-h monthly Free allowance).
- **Teardown:** verified `{"tls": 0, "vms": 0, "vpcs": 0}` in `inventory-after.json`.
- **Execution revision:** `1cc06b055c52f6d0ff425072b1e5c9b425571ea9` (engine image `sha256:c8feee66b464fc196a99777bd0e2a9d9fe1d782cb4323c4be41b57b839fed8da` identical on `api` and `edge`; `migrate: exited 0`; all four readiness checks `200`; PostgreSQL `pg_stat_statements` preflight `enabled: true, statements: true, version: 150016, 0 errors`; Redis telemetry preflight `enabled: true, 0 errors`; managed TLS route `f32-1959fd661893.style.dev`). Telemetry re-analysis verified at `f012e7917f0de6bd2805ff722a0fa04a78b8c3fc`.
- **Raw archive:** all 13 sealed run directories (305 files verified with `sha256sum -c checksums.sha256`, 696 MiB uncompressed) are preserved in `.local/f3.2/archives/f3.2-pilot-ladder-20261207.tar.gz` (36 MiB compressed, SHA-256 `04b4b288b4889689f773a4f0a837a24c397220d7aaed5a74802c5c2a8918d8ab`), and every run's `checksums.sha256`, `manifest.json`, `plan.json`, `run/*`, and compact `analysis/*` outputs are committed here.

## Live Gate 5 & pilot ladder results

Every trial reset PostgreSQL and Redis cleanly before provisioning (`reset-*.json` all `migrate: exited 0`, all readiness checks `200`). Latency is scheduled-send to contiguous canonical body applied (`measure_through_drain`) on the single Linux generator monotonic clock.

| Run | Layout | Schedule (w/m/d s) | Writes | Measure bodies | p50 / p95 / p99 (ms) | Gen lag p99 (ms) | PG / API / Edge / Redis cgroup CPU% | DB pool wait s/s (API / Edge) | Redis out (KB/s) | Telemetry checks | Gate 5 |
| --- | --- | --- | ---: | ---: | --- | ---: | --- | --- | ---: | --- | --- |
| `gate5-C` | 3r / 1 rm | 0/2/5 @ 1/s | 2/2 | 6/6 | — (fn) | — | — | — | — | 6/7 (`coverage` 2s) | **pass** (2/2/3/6/6/6) |
| `gate5-D` | 8r / 8 rm | 0/4/5 @ 4/s | 16/16 | 16/16 | — (fn) | — | — | — | — | **pass** (7/7) | **pass** (16/16/8/16/16/16) |
| `pilot-smoke` | 8r / 1 rm | 10/5/5 @ 5/s | 75/75 | 200/200 | 157.6 / 263.8 / 278.3 | 1.04 | 8.3 / 1.9 / 2.9 / 1.5 | 0.00 / 0.00 | 18.6 | **pass** (7/7) | note¹ |
| `50x5-C` | 50r / 1 rm | 30/120/10 @ 5/s | 750/750 | 30,000/30,000 | 185.5 / 313.1 / 349.3 | 1.23 | 29.4 / 9.9 / 7.5 / 2.7 | 1.00 / 2.45 | 84.7 | **pass** (7/7) | note¹ |
| `50x5-D` | 50r / 8 rm | 30/120/10 @ 5/s | 750/750 | 3,750/3,750 | 159.6 / 273.4 / 333.2 | 1.22 | 6.6 / 1.9 / 1.9 / 2.0 | 0.00 / 0.00 | 16.4 | **pass** (7/7) | **pass** (4,687/4,687) |
| `50x10-C` | 50r / 1 rm | 30/120/10 @ 10/s | 1,500/1,500 | 60,000/60,000 | 192.2 / 346.6 / 389.5 | 1.25 | 32.6 / 10.2 / 11.7 / 3.7 | 0.78 / 4.76 | 163.4 | **pass** (7/7) | note¹ |
| `50x10-D` | 50r / 8 rm | 30/120/10 @ 10/s | 1,500/1,500 | 7,500/7,500 | 163.2 / 280.0 / 306.4 | 1.26 | 13.9 / 4.1 / 3.9 / 2.1 | 0.00 / 0.00 | 26.3 | **pass** (7/7) | note¹ |
| `100x5-C` | 100r / 1 rm | 30/120/10 @ 5/s | 750/750 | 60,000/60,000 | 203.8 / 343.1 / 387.6 | 1.29 | 36.7 / 13.9 / 11.7 / 3.7 | 6.13 / 10.96 | 163.3 | **pass** (7/7) | **pass** (75,000/75,000) |
| `100x5-D` | 100r / 8 rm | 30/120/10 @ 5/s | 750/750 | 7,500/7,500 | 181.8 / 307.9 / 340.4 | 1.27 | 17.7 / 4.4 / 4.9 / 2.1 | 0.00 / 0.04 | 26.2 | **pass** (7/7) | **pass** (9,374/9,374) |
| `200x5-C` | 200r / 1 rm | 30/120/10 @ 5/s | 750/750 | 120,000/120,000 | 230.7 / 392.6 / 471.8 | 1.20 | 48.3 / 20.0 / 18.1 / 5.9 | 22.93 / 36.77 | 321.1 | **pass** (7/7) | **pass** (150,000/150,000) |
| `200x5-D` | 200r / 8 rm | 30/120/10 @ 5/s | 750/750 | 15,000/15,000 | 202.5 / 332.3 / 357.3 | 1.27 | 26.8 / 8.7 / 6.1 / 2.6 | 0.32 / 0.54 | 45.8 | **pass** (7/7) | **pass** (18,750/18,750) |
| `overhead-on` | 100r / 1 rm | 15/60/10 @ 5/s | 375/375 | 30,000/30,000 | 220.9 / 442.8 / 832.6² | 9.76 | 35.2 / 13.1 / 10.4 / 3.6 | 5.74 / 10.51 | 163.3 | **pass** (7/7) | note¹ |
| `overhead-off` | 100r / 1 rm | 15/60/10 @ 5/s | 375/375 | 30,000/30,000 | 207.8 / 360.4 / 431.5 | 19.00 | — (collector off) | — | — | — | — |

¹ On `smoke`, `50x5-C`, `50x10-C`, `50x10-D`, and `overhead-on`, a small number of readers completed the final sequence via piggyback on the preceding history fetch and closed their WebSocket just before the outbox worker published the final hint (for example `37,481` vs `37,500` on `50x5-C`), while `100%` of canonical bodies were verified applied (`0` missing, `0` errors). On `100x5-C`, `100x5-D`, `200x5-C`, `200x5-D`, `50x5-D`, `gate5-C`, and `gate5-D`, all 6 Gate 5 checks matched to the exact unit.

² `overhead-on` ran at `07:59:40Z`–`08:01:05Z` UTC during a brief Freestyle public TLS ingress jitter episode confirmed independently by `probe-generator` (`10` probes with TLS/HTTP ≥ 50 ms, peaking at `tls=372.3 ms` and `http_total=547.5 ms` on a static `GET /` → `404`, versus max `63.8 ms` on `100x5-C` and `97.9 ms` on `200x5-C`). Server-side `API history` p99 (`97.2 ms` vs `95.8 ms` on `100x5-C`), `Edge reval` p99 (`94.5 ms` vs `95.0 ms`), and `f3load` client CPU (`11.86 s` ON vs `12.00 s` OFF) were unchanged. Comparing clean-ingress telemetry-ON (`100x5-C`, `p50=203.8 / p99=387.6 ms`) against telemetry-OFF (`overhead-off`, `p50=207.8 / p99=431.5 ms`) shows no measurable collector overhead while proving why continuous external ingress probing and paired C/D blocking are necessary.

## Key architectural finding: Go DB pool churn vs Redis headroom

Full-stack instrumentation exposed the dominant hot-room bottleneck directly:

1. **Redis (strictly capped at 1.0 vCPU / 2 GiB) is not saturated.** Even at `200×5 Cell C` (`1,000` deliveries/s, `200` subscriptions, `150,000` broker frames), Redis uses `5.9%` of its 1 vCPU cap, `1.49 MiB` peak heap (`13.68 MiB` RSS), and `321.1 KB/s` outbound network. Worker `publish` averages `1.08 ms` and Edge `hint_write` averages `0.05 ms` (`p99 = 0.50 ms`).
2. **PostgreSQL SQL execution itself is fast.** At `200×5 Cell C`, `pg_stat_statements` records `210,497` interior calls (`1,799/s`) totaling only `20.49 s` of execution time across `117 s` (`4.4%` of the 4-vCPU PostgreSQL host): edge per-hint revalidations (`117,119` calls) average **`0.045 ms`** and API history fetches (`82,833` calls) average **`0.133 ms`**, with `0.999976` buffer-cache hit ratio.
3. **Stock Go `database/sql` connection pools (`MaxOpen/MaxIdle`: API `16/4`, Edge `12/4`) dominate hot-room latency and PostgreSQL kernel CPU.** Because `MaxIdleConns=4` is far below `MaxOpenConns`, `api` closes `45.0` idle connections/s and `edge` closes `30.0`/s — forcing PostgreSQL to fork and tear down ~`75` backend processes per second. Consequently, PostgreSQL's `50.2%` host CPU is majority kernel/system (`26.3% sys + 5.5% softirq` vs `18.4% user`), while `api` waits `22.93 s/s` (`603 waits/s`) and `edge` waits `36.77 s/s` (`952 waits/s`) on connection acquisition — pushing `API history` to `41.6 ms` mean (`p99 = 127.0 ms`) and `Edge reval` to `40.8 ms` mean (`p99 = 185.6 ms`).

This cleanly frames the F3.2 → F4 hypothesis: in F4, A3 room-level aggregation will cut Redis subscriptions (`200 → 1` or `100 → 1`) and broker frames by `100×`–`200×`, while PostgreSQL per-hint revalidations and history fetches remain unchanged — directly testing whether broker savings translate into end-to-end latency gains under bottleneck migration.

## Telemetry analyzer refinement after live review

Re-analyzing the 12 sealed telemetry runs exposed two strictness bugs in `analyze_telemetry.py` when run on real Freestyle Linux 6.1.102 VMs (which lack `CONFIG_PSI=y` and run `f3load` directly on the generator host with `--no-cgroup`):
- `collector_health` previously failed on sample-0 `host/pressure_missing/{cpu,memory,io}` kernel capability notices. It now classifies sample-0 `pressure_missing` notices as benign **only** when that pressure resource never appears anywhere in the role file, handles list-form `sample_stop.errors` per entry, and requires `sample_stop` presence.
- `resource_hygiene` previously flagged `generator` in `oom_missing_roles` even when `sources.cgroup.enabled` was `false`, while checking OOM only at role granularity. It now treats disabled cgroups as not-applicable solely for non-container roles (`generator`) and enforces **per-container** OOM coverage across all container targets (`api:api`, `api:worker`, `api:ingress`, `edge:edge`, `postgres:postgres`, `redis:redis`).

## Artifact map

- `inventory-before.json`, `inventory-after.json`, `deploy.json`, `route.json`, `gate5.json`, `teardown.json`, `window-*-utc.txt`, `reset-*.json`, `pilot-*.json` — driver records.
- `runs/<slug>/` — per-run `manifest.json`, `plan.json`, `checksums.sha256` (exact hashes of all raw files in the 36 MiB archive), `run/*`, and `logs/f3load.log`.
- `analysis/<slug>/` — client `summary.json`, `qualification.json`, `flags.json`, `*.csv` (excluding multi-MB `recipients.csv`), telemetry `telemetry_summary.json`, `telemetry_checks.json`, `gate5_reconciliation.json`, and deterministic SVGs (`latency-waterfall.svg`, `role-utilization.svg`, `fanout-conservation.svg`).
- `summary.json` — machine-readable summary of all 13 runs.
- `checksums.sha256` — SHA-256 checksums for every file in this archive directory.
