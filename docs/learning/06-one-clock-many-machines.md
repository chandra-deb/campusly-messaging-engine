# Chapter 6: One Clock, Many Machines

**Distributed complete-body measurement, conservation, and the pool-churn limit**

Status: **F3.2 OWNER-ACCEPTED (7 DECEMBER 2026), LOCALLY MERGED TO `main`,
AND TAGGED `f3.2-verified` (NO PUSH).** Execution revision `bfd1ea3`
(engine Go source identical to `1cc06b0`; telemetry analyzer `f012e79`),
baseline evidence archive anchored at `b483dea`, verified and cross-family
audited (`PASS`) at `1ddebb6`, with owner `approval.json` records issued
at `2026-12-07T13:43:07Z` (`cells/cell-C/acceptance.json` and
`cells/cell-D/acceptance.json` both `accepted: true`, `5/5` each under
`aggregate_trials.py --require-approved`). The evidence is the
[F3.2 ledger](../engineering/evidence/F3.2.md), the frozen
[manifest](../experiments/f3.2/manifest.json), and the
[baseline archive](../experiments/f3.2/baseline/README.md). Teach-back, F6
coursework assembly, submission, publication, push, and F4/F5 remain separate.

Chapter 5 ended on one host: sender, readers, API, worker, edge,
PostgreSQL and Redis shared a Codespace and a clock. F3.2 moves the same
question onto five disposable Freestyle guests: an API guest carrying the
API, outbox worker and ingress proxy; an edge guest; a PostgreSQL guest; a
Redis guest; and a generator guest. The measured path now crosses a public
TLS edge, a private VPC and four service guests. The question has not
changed:

> When the sender is told the message is committed, how long until another
> authorized person has the **whole body** in front of them, and what is the
> first thing that stops it from being fast?

What changes is the number of ways to produce a precise, convincing, and
wrong answer. Four of them were real in these runs.

The lab keeps the controls separate. The provider's public firewall admits
only 80, 443 and 53. A managed TLS route targets the ingress proxy on the
API guest. Inside the VPC, five explicit allow rules admit only the service
paths the architecture needs. The proxy is the only externally published
service surface; API, worker and edge administration listeners are bound to
guest loopback, and the collectors use role-local read-only credentials.

```mermaid
flowchart LR
    CLIENT["Public client"]
    GEN["Generator guest: f3load trial and probe-generator"]
    subgraph PUBLIC["Public admission"]
        PUBFW["Guest firewall: 80, 443, 53 only"]
        TLS["Freestyle managed TLS route"]
    end
    subgraph VPC["Service VPC 10.66.32.0/24"]
        PROXY["Ingress proxy on api guest port 18080"]
        API["Go API on api guest port 8090"]
        WORKER["Outbox worker on api guest port 8091"]
        EDGE["Go edge on edge guest port 8092"]
        PG["PostgreSQL on postgres guest port 5432"]
        REDIS["Redis on redis guest port 6379"]
        subgraph OBS["Role-local telemetry on loopback only"]
            COL["Collectors and probes"]
        end
    end
    VRULES["Five explicit VPC allow rules"]
    CLIENT -->|"HTTPS and WSS 443"| PUBFW
    GEN -->|"HTTPS /v1, GET /, and WSS /v1/ws"| PUBFW
    PUBFW -->|"TLS terminated by provider"| TLS
    TLS -->|"HTTP to 18080"| PROXY
    PROXY -->|"/v1/ws"| EDGE
    PROXY -->|"/v1 paths other than /v1/ws"| API
    VRULES -.-> EDGE
    VRULES -.-> PG
    VRULES -.-> REDIS
    API -->|"TCP 5432"| PG
    WORKER -->|"TCP 5432 lease and mark"| PG
    WORKER -->|"TCP 6379 PUBLISH"| REDIS
    EDGE -->|"TCP 6379 SUBSCRIBE"| REDIS
    EDGE -->|"TCP 5432 revalidate"| PG
    COL -.->|"loopback ops scrape"| API
    COL -.->|"loopback ops scrape"| WORKER
    COL -.->|"loopback ops scrape"| EDGE
    COL -.->|"loopback f32_telemetry"| PG
    COL -.->|"loopback monitor ACL"| REDIS
```

The topology matters to the measurement: the generator reaches the same
public ingress as a real client and has no VPC route to the database or
broker. That is why an ingress jitter episode is visible to the generator
but cannot be mistaken for database work.

## The first lie: eight rooms, one sequence number

Cell D sends the same 750 writes as Cell C, but distributes them over eight
balanced rooms with 25 readers each. Every room's first message has
`seq = 1`. The committed canonical history therefore contains eight
different messages with `seq = 1` — one per room. A scratch join on
sequence alone collapses those eight messages into one bucket and turns
18,750 recipient observations into a table that looks cleaner than the run
was. In Cell C the same join works because there is only one room. That is
the trap: a pipeline can pass the hot-room cell and still be structurally
wrong for the balanced cell.

The analyzer keys canonical messages by `(room_id, seq)` at
[analyze.py:1472](../experiments/f3.2/analysis/analyze.py#L1472), and
expected recipient observations by `(room_id, seq, recipient)` at
[analyze.py:1735](../experiments/f3.2/analysis/analyze.py#L1735). The Go
reader applies a second, earlier check: for a trial it rejects any hint
whose `conversation_id` does not equal the reader's configured room
([read.go:201](../../internal/f3/read.go#L201)) and records
`reader_invalid_hint`, failing that reader. A hint for room one cannot
silently become a room-six delivery just because both rooms happen to be at
sequence one.

Independence matters as much as qualification. After the load client
exits, `trial.py` opens each room's authorized history as the original
sender, walks every page, refuses a sequence gap
([trial.py:301](../../scripts/f3.2/trial.py#L301),
[trial.py:312](../../scripts/f3.2/trial.py#L312)), and writes
`raw/canonical.jsonl` with each message ID and body digest. That audit does
not trust the sender ACKs or the recipient records; it is a separate read of
committed state. The analyzer then compares the recipient's message ID and
body digest with the canonical record
([analyze.py:1932](../experiments/f3.2/analysis/analyze.py#L1932)). Finally,
the Cell D Gate 5 check asserts that the canonical file really contains
eight distinct rooms with `seq = 1`
([cluster.py:1091](../../scripts/f3.2/cluster.py#L1091)). If a future change
collapses the rooms, the Gate fails rather than quietly reporting a faster
run.

The invariant is narrow and absolute:

> A sequence number is an identity only inside its room. A recipient result
> is evidence only when room, sequence and reader all match. The canonical
> snapshot must be fetched independently of the ACKs it is used to verify.

## The second lie: a precise subtraction across two clocks

The hint carries the outbox event's `created_at`, a database timestamp
([worker.go:244](../../internal/outbox/worker.go#L244)). The worker acts on
the API guest's wall clock. The reader applies the body on the generator
guest at a monotonic instant. Subtract the outbox host's wall time from
the generator's monotonic applied time and you get a number with
nanosecond digits and no meaning. The timestamps have different origins,
different rates under load, and no shared epoch. A guest clock stepped
backwards can even make the interval negative.

The measurement deliberately refuses that arithmetic. F3.2 measures one
endpoint, scheduled send to contiguous canonical body applied, and stamps
both ends in one Linux process on the generator guest. `RunTrial` refuses a
non-Linux host because the harness depends on `CLOCK_MONOTONIC`
([trial.go:25](../../internal/f3/trial.go#L25)); `MonotonicNS` is the single
ruler ([clock_linux.go:21](../../internal/f3/clock_linux.go#L21)). The due
time is recorded before the POST ([send.go:183](../../internal/f3/send.go#L183));
the applied time is recorded after the reader has verified the contiguous
sequence and digested the body, immediately before advancing the cursor
([read.go:436](../../internal/f3/read.go#L436)). Everything between those
two stamps — ingress, commit, outbox claim, Redis publish, edge
revalidation, WebSocket write, history fetch, client apply — is inside the
same interval, on the same clock. The open-loop interval also includes any
generator scheduling lag between the due time and the actual POST; the trial
records that lag separately, so a slow client is visible rather than
silently credited to the service.

The other four guests still have clocks. Their samples are useful witnesses,
not co-equal rulers. A collector writes `CLOCK_MONOTONIC` and
`CLOCK_REALTIME` as separate fields and carries a clock-domain label
([collector.py:680](../../scripts/f3.2/telemetry/collector.py#L680)). The
cluster driver probes each guest four times with `date +%s%N`, keeps the
sample with the smallest round trip, and computes

```text
skew_ns        = |guest_time - midpoint(t0, t1)|
sync_uncertainty_ns = skew_ns + rtt_ns / 2
```

([cluster.py:555](../../scripts/f3.2/cluster.py#L555),
[cluster.py:569](../../scripts/f3.2/cluster.py#L569)). This is not NTP
discipline and it does not synchronize anything. It is a measured bracket:
the smallest round trip gives the tightest available bound on how far the
guest's clock may sit from the controller's timeline. Four cheap probes are
enough to expose a bad host; they are not enough to claim nanosecond
agreement. The driver also fails closed if the controller's own wall clock
steps backwards during a probe.

The analyzer turns that bound into two windows. It maps the generator's
monotonic markers into wall time using the generator's **own** bracket
samples, never another host's clock
([analyze_telemetry.py:498](../experiments/f3.2/analysis/analyze_telemetry.py#L498)),
and it derives durations from the generator's monotonic values rather than
from two wall anchors ([analyze_telemetry.py:562](../experiments/f3.2/analysis/analyze_telemetry.py#L562)).
For each service role it computes

```text
delta = generator_uncertainty + role_uncertainty
      + generator_offset_drift + role_offset_drift
```

([analyze_telemetry.py:592](../experiments/f3.2/analysis/analyze_telemetry.py#L592)).
The **interior** window keeps only samples whose wall start is at least
`warmup_end + delta` and whose wall end is at most `measure_end - delta`
([analyze_telemetry.py:621](../experiments/f3.2/analysis/analyze_telemetry.py#L621)).
If fewer than two interior samples remain, the analyzer either uses a
bracketing pair or marks the window unavailable; it never fabricates a rate
from an uncovered window
([analyze_telemetry.py:628](../experiments/f3.2/analysis/analyze_telemetry.py#L628)).
Those samples can be attributed to the measure window with the stated
confidence. The **outer** window is simply the first and last sample
([analyze_telemetry.py:654](../experiments/f3.2/analysis/analyze_telemetry.py#L654)),
and is used for exact integer conservation because monotonic counters do
not need boundary attribution.

This is the whole trick, stated precisely: **one Linux generator monotonic
clock is the ruler for a measurement that spans five machines.** The two
endpoints share that clock; every other host sample is a bounded witness.
The machine boundary is a declared uncertainty, not a silent join. The
chapter can say "this query ran during the interior window." It cannot say
"this query consumed 3.2 ms of the reader's 230.7 ms wait." That
decomposition would require a synchronized clock the experiment does not
have.

```mermaid
sequenceDiagram
    autonumber
    participant Gen as Generator process
    participant API as Go API
    participant PG as PostgreSQL
    participant WK as Outbox worker
    participant RD as Redis
    participant ED as Edge
    Gen->>API: Scheduled POST with t_mono due time
    API->>PG: Lock room, authorize, insert message and outbox
    API-->>Gen: 200 ACK with canonical seq
    WK->>PG: Claim one leased outbox row
    WK->>RD: PUBLISH Hint v1
    RD-->>ED: One frame per A2 subscription
    ED->>PG: Membership revalidation
    ED-->>Gen: Authorized WebSocket hint
    Gen->>API: GET history after applied cursor
    API->>PG: Authorized history snapshot
    API-->>Gen: Canonical body page
    Gen->>Gen: Apply only seq equals cursor plus one
    Note over Gen: scheduled_to_body uses only this clock
```

The diagram shows the path, not a subtraction recipe. The worker's publish
instant and the edge's revalidation instant are diagnostic host events.
They are never added to, or subtracted from, the generator's interval.

## The third lie: the collector did it

During the qualification ladder, before the baseline manifest was frozen,
the lab ran an observer-overhead A/B at `100 readers × 5 sends/s` in the hot
room. `overhead-on` reported p50 / p95 / p99 of
`220.9 / 442.8 / 832.6 ms`; `overhead-off` reported
`207.8 / 360.4 / 431.5 ms`. The obvious story was that the telemetry
collector had added a 400 ms tail. The story was wrong, and the instrument
that disproved it was already running. This is the `08:00 UTC` ghost
jitter: a real external event that looked exactly like our own overhead.

`probe-generator` polls the managed ingress with a plain `GET /` and treats
`404` as success
([cluster.py:645](../../scripts/f3.2/cluster.py#L645),
[cluster.py:647](../../scripts/f3.2/cluster.py#L647)). The
proxy classifies only `/v1/ws` and clean `/v1/` paths as routes; everything
else is answered by the proxy itself and never reaches an upstream
([main.go:284](../../deployments/cluster/proxy/main.go#L284),
[main.go:369](../../deployments/cluster/proxy/main.go#L369)). A 404 on `/`
therefore proves DNS, TCP, TLS and HTTP time-to-first-byte through the
public edge while adding no request to the API or the measured route.

At `07:59:40Z–08:01:05Z UTC` the probe caught a brief Freestyle public TLS
ingress jitter episode: ten samples at or above 50 ms, peaking at
**`tls = 372.3 ms`** and **`http_total = 547.5 ms`**. The clean
`100×5 C` and `200×5 C` runs peaked at `63.8 ms` and `97.9 ms`. Server-side
work did not move: API history p99 was `97.2 ms` on the affected run versus
`95.8 ms` on the clean run; edge revalidation p99 was `94.5 ms` versus
`95.0 ms`. Client CPU was `11.86 s` with telemetry on and `12.01 s` with it
off. Comparing clean-ingress telemetry-on (`p50 = 203.8 ms`,
`p99 = 387.6 ms`) with telemetry-off (`207.8 / 431.5 ms`) showed no
measurable collector overhead.

The lesson is not "the network is noisy." The lesson is that the public
ingress is part of the system under test, and a single unpaired cell at the
wrong minute would have published an 832 ms p99 as a service result. F3.2
therefore keeps continuous external probes and randomized paired C/D
blocks. It also refuses to subtract a ping from a latency percentile: a
fresh TLS handshake and a reused history GET take different paths, and the
experiment cannot establish a stable relationship between them.

## The fourth lie: 0.04 ms of SQL inside a 42 ms handler

The obvious suspect for a hot room is the broker, so Redis was capped at
`1.0 vCPU / 2 GiB` to make saturation visible
([compose.redis.yaml:29](../../deployments/cluster/compose.redis.yaml#L29),
[compose.redis.yaml:30](../../deployments/cluster/compose.redis.yaml#L30)).
It never came close. Across the five Cell C trials Redis used `5.0%–6.1%`
of its one-vCPU cap, held `1.42 MiB` of peak heap, and moved
`320.0–321.1 KiB/s` outbound. Worker `publish` averaged `0.75–1.16 ms`;
edge `hint_write` averaged `0.051–0.054 ms` with p99 `0.496 ms`. Roughly
150,000 fanout frames per trial did not make Redis the line.

PostgreSQL's SQL was barely working either. The per-hint revalidation
statement averaged `0.036–0.054 ms` across roughly 117,000 calls; the API
history statement averaged `0.111–0.150 ms` across roughly 82,000–85,000
calls. The top
`pg_stat_statements` statements consumed `17.6–22.1 s` of execution across
the 117 s interior window — under `5%` of the four-vCPU guest — with a
`0.999976–0.999978` cache hit ratio and zero deadlocks. Query execution was
not the bottleneck.

In Cell C the handlers were still slow: `37.2–59.7 ms` mean for API history
and `41.4–44.4 ms` for edge revalidation. The `0.04 ms` query was sitting
inside a `42 ms` handler. The missing time was queueing in front of the
database, and `sql.DBStats` made it visible.

Stock Go `database/sql` defaults are `MaxOpenConns = 16` with
`MaxIdleConns = 4` for the API, `12 / 4` for the edge, and `4 / 2` for the
worker ([main.go:31](../../cmd/messaging/main.go#L31),
[main.go:33](../../cmd/messaging/main.go#L33),
[main.go:39](../../cmd/messaging/main.go#L39),
[main.go:40](../../cmd/messaging/main.go#L40),
[main.go:668](../../cmd/messaging/main.go#L668)). At several hundred
concurrent handlers, four idle slots are almost always exhausted. A
returning connection finds the idle pool full and is closed; the next burst
opens a new connection and PostgreSQL forks a new backend. The pool exports
exactly those counters through `WriteDBPool`
([metrics.go:124](../../internal/metrics/metrics.go#L124)): `MaxIdleClosed`,
`WaitCount`, and `WaitDuration`
([metrics.go:137](../../internal/metrics/metrics.go#L137),
[metrics.go:139](../../internal/metrics/metrics.go#L139),
[metrics.go:142](../../internal/metrics/metrics.go#L142)).

Across all ten baseline trials, `MaxIdleConns = 4` produced roughly
**`62–76` idle connection closes per second** — `api 44–47/s` plus
`edge 29–30/s` in Cell C; `api 32–35/s` plus `edge 30/s` in Cell D. Each
close ends a PostgreSQL backend, and the next burst forks another. The CPU
profile is consistent with PostgreSQL spending its time creating
and tearing down backends rather than executing queries. In Cell C its kernel `system` CPU was
**`25.3%–28.4%`**, consistently above `user` CPU at `18.1%–19.6%`; in Cell D
the same inversion held at `16.8%–17.9%` system versus `9.2%–9.9%` user.
Under the hot room's 8× fanout, the API pool accumulated
`20.6–32.9 s/s` of aggregate wait and the edge pool `37.5–39.9 s/s`. Those
are goroutine-seconds per wall second, not per-request latencies: many
callers were waiting at once. The result was a handler mean of `37–60 ms`
around a `0.04 ms` query.

```mermaid
flowchart TD
    REQ["Handler requests a database connection"] --> POOL["database/sql pool"]
    POOL -->|"idle connection available"| REUSE["Reuse existing connection"]
    POOL -->|"under MaxOpenConns but no idle slot"| OPEN["Open a new connection"]
    POOL -->|"MaxOpenConns reached"| WAIT["WaitCount and WaitDuration grow"]
    subgraph PGK["PostgreSQL 4 vCPU guest"]
        FORK["Fork a backend process"]
        SQL["Execute SQL in 0.036 to 0.150 ms"]
        EXIT["Backend process exits"]
    end
    OPEN --> FORK
    REUSE --> SQL
    FORK --> SQL
    SQL --> RETURN["Handler returns the connection"]
    RETURN --> FULL{"Idle pool already has 4 connections"}
    FULL -->|"yes"| CLOSE["MaxIdleClosed increments and the connection closes"]
    FULL -->|"no"| KEEP["Connection stays idle"]
    CLOSE --> EXIT
    EXIT -->|"next burst reopens"| OPEN
    WAIT --> HANDLER["Handler mean 37 to 60 ms"]
    SQL --> HANDLER
    CLOSE --> KERNEL["Kernel fork and teardown CPU"]
    KERNEL --> SYSCPU["PostgreSQL system CPU above user CPU"]
    SYSCPU -->|"more scheduling pressure"| WAIT
```

This is a mechanism supported by the counters, not a controlled
single-variable proof. F3.2 did not tune the pool and rerun the cell. That
is deliberate: the frozen manifest fixed stock pools, and changing them
inside the A2 baseline would have confounded the comparison. The mechanism
is strong enough to state as the best explanation of the measured handler
waits; it is not strong enough to claim an exact causal share. A pool-size
experiment belongs in its own cell.

## Invariants and evidence conservation

F3.2's claims survive only because the measurement refuses several
convenient shortcuts. The table below is the contract a reviewer should
hold the chapter to.

| Invariant | Why it exists | Where it is expressed or observed |
| --- | --- | --- |
| One endpoint, one clock | A hint is not a body; a sender ACK is not delivery. Cross-host timestamps cannot be subtracted. | Scheduled send and applied body are stamped in one generator process: [trial.go:25](../../internal/f3/trial.go#L25), [send.go:183](../../internal/f3/send.go#L183), [read.go:436](../../internal/f3/read.go#L436). |
| Room-qualified identity plus an independent canonical oracle | `seq = 1` occurs once per room; a sequence-only join loses rooms and readers. ACKs cannot verify themselves. | Canonical key `(room_id, seq)`: [analyze.py:1472](../experiments/f3.2/analysis/analyze.py#L1472); recipient key `(room_id, seq, reader)`: [analyze.py:1735](../experiments/f3.2/analysis/analyze.py#L1735); post-run audit: [trial.py:301](../../scripts/f3.2/trial.py#L301); eight-room Gate 5 assertion: [cluster.py:1091](../../scripts/f3.2/cluster.py#L1091). |
| Gate 5 six-point conservation | Writes, subscriptions, broker deliveries, received frames, WebSocket hints and applied bodies must reconcile. A missing counter is not a zero. | Six checks in [analyze_telemetry.py:2547](../experiments/f3.2/analysis/analyze_telemetry.py#L2547), invoked by the functional gate at [cluster.py:1086](../../scripts/f3.2/cluster.py#L1086). |
| Outer window for integers, interior window for rates | Outer boundaries capture whole-run monotonic deltas while interior boundaries exclude `sync_uncertainty_ns` edges for unbiased rate attribution; any early WebSocket close after recovery-fetch completion still shows up in Gate 5 while 100% of bodies are verified on the generator clock. | Outer first/last sample: [analyze_telemetry.py:654](../experiments/f3.2/analysis/analyze_telemetry.py#L654); interior boundary exclusion: [analyze_telemetry.py:621](../experiments/f3.2/analysis/analyze_telemetry.py#L621); clean reader exit after recovery: [read.go:251](../../internal/f3/read.go#L251), [read.go:286](../../internal/f3/read.go#L286). |
| Strict Redis cgroup cap | The broker must be provably capped at `1.0 vCPU / 2 GiB`, or "Redis has headroom" is not a controlled statement. | Compose cap: [compose.redis.yaml:29](../../deployments/cluster/compose.redis.yaml#L29), [compose.redis.yaml:30](../../deployments/cluster/compose.redis.yaml#L30); analyzer reads the cgroup quota and memory limit and **fails** under `--strict-redis-cap` on a mismatch: [analyze_telemetry.py:2159](../experiments/f3.2/analysis/analyze_telemetry.py#L2159). |
| Least-privilege telemetry | The observer must not be able to change the service or read its content. | `f32_telemetry` is `NOSUPERUSER`, has no schema rights, gets `pg_read_all_stats`, and defaults to read-only transactions: [init-telemetry.sh:13](../../deployments/cluster/init-telemetry.sh#L13), [init-telemetry.sh:21](../../deployments/cluster/init-telemetry.sh#L21); the pg client also forces `default_transaction_read_only=on` and a 5 s statement timeout: [services.py:350](../../scripts/f3.2/telemetry/services.py#L350). Redis `monitor` is `resetchannels -@all +ping +info +pubsub\|numsub`: [compose.redis.yaml:52](../../deployments/cluster/compose.redis.yaml#L52); the collector issues only `INFO` and `PUBSUB NUMSUB`: [services.py:812](../../scripts/f3.2/telemetry/services.py#L812). |
| `require_telemetry_pass` | A trial with a telemetry hole must not become baseline evidence merely because its client numbers look good. | Declared in the frozen manifest: [manifest.json:199](../experiments/f3.2/manifest.json#L199). All ten candidate trials report `telemetry = pass` (`7/7`). **Audit note:** the flag is a manifest policy, not a branch read by the per-trial analyzer; today it is satisfied by evidence review, not by a hard eligibility gate. F4 should wire it into trial eligibility. |
| Trial-level, non-pooled aggregation | Five independent trials are the unit. Pooling the 675,000 measure bodies would manufacture a pseudo-sample and make the tail look more precise than the design supports. | Per-trial nearest-rank percentiles are read at [aggregate_trials.py:417](../experiments/f3.2/analysis/aggregate_trials.py#L417); the cell descriptive block summarizes five trial values at [aggregate_trials.py:625](../experiments/f3.2/analysis/aggregate_trials.py#L625). |
| Preserve every failed or interrupted attempt | A benchmark that reruns until green hides its failure modes and inflates confidence. | Three prior attempts are preserved with analyses in `baseline/preserved-attempts/`; the driver seals evidence in a `finally` block even when recovery fails: [cluster.py:975](../../scripts/f3.2/cluster.py#L975). |
| Reset before every trial | A warm database or surviving pool makes trials incomparable. | PostgreSQL volume is dropped and the one-shot migration runs before roles restart: [cluster.py:778](../../scripts/f3.2/cluster.py#L778); API, worker and edge are force-recreated so no pool connection survives. |

The `require_telemetry_pass` note is not a defect in the measured result:
all ten trials did pass. It is a gap between a frozen policy and its
mechanical enforcement, and it is exactly the kind of gap an independent
audit should catch before acceptance.

A trial's lifecycle is also part of the evidence discipline. A failed
prepare is preserved before any load starts; a completed run is sealed even
when controller recovery reports errors; classification is derived from
checks and flags; and owner acceptance is a separate artifact, not a
transition the analyzer can take on its own.

```mermaid
stateDiagram-v2
    [*] --> Planned
    Planned --> Prepared: prepare exits 0
    Planned --> PreservedAttempt: prepare fails with URLError
    Prepared --> Observing: four clock probes and collectors
    Observing --> Running: detached f3load
    Running --> Sealed: exit code, audit and checksums
    Running --> Sealed: controller stop interruption with evidence recovered
    Sealed --> Candidate: qualification candidate
    Sealed --> Rejected: correctness flag
    Sealed --> Incomplete: missing evidence
    Candidate --> AwaitingOwner: no approval.json
    Candidate --> Accepted: owner approval.json
    PreservedAttempt --> [*]
    Rejected --> [*]
    Incomplete --> [*]
    AwaitingOwner --> [*]
    Accepted --> [*]
    note right of AwaitingOwner : Analysis never marks a trial accepted
    note right of Accepted : Merge and tag remain separate authorizations
```

## Baseline results and the F4 bridge

The frozen manifest fixed `200 readers × 5 sends/s`, fixed arrivals,
128-byte bodies, `30 s` warmup / `120 s` measure / `10 s` drain, stock pools
(`api 16/4`, `edge 12/4`, `worker 4/2`), five balanced randomized paired
C/D blocks with seeds `3001..3005`, and the strict Redis cap. Every trial
began with a dropped and re-migrated PostgreSQL volume and force-recreated
API, worker and edge processes; Redis is non-persistent and carries no
trial state. Ten of ten valid trials reached
`qualification_status = candidate`, `eligible_for_owner_approval = true`,
and telemetry `7/7`; **675,000 of 675,000 measure bodies** were verified
applied (`600,000` in Cell C, `75,000` in Cell D), with zero skipped offers,
zero missing or mismatched bodies and zero slow-consumer closes.

| Cell | Layout | p50 median | p95 median | p99 median | Measure bodies, 5 trials |
| --- | --- | ---: | ---: | ---: | ---: |
| C | 200 readers, 1 hot room | **230.7 ms** | **388.0 ms** | **507.9 ms** | 600,000 |
| D | 200 readers, 8 balanced rooms | **196.7 ms** | **329.6 ms** | **360.6 ms** | 75,000 |

The body counts are cell totals over five trials. Per trial, Cell C produces
120,000 measure bodies and Cell D 15,000; these are measure-cohort bodies
only, not warmup. The percentile columns remain five-trial medians, not
pooled recipient percentiles.

The ranges and IQRs are part of the result, not decoration:

- **Cell C p50** `225.3–270.9 ms` (IQR `15.4`); **p95** `374.4–465.3 ms`
  (IQR `21.8`); **p99** `448.8–583.7 ms` (IQR `70.1`).
- **Cell D p50** `189.8–197.3 ms` (IQR `5.8`); **p95** `325.0–330.7 ms`
  (IQR `1.5`); **p99** `353.8–404.9 ms` (IQR `5.4`).

Each cell statistic summarizes five independent per-trial nearest-rank
percentiles. Recipients are never pooled across trials. The paired result
is sharper than either cell alone: **5 of 5 blocks had C slower than D** at
p50, p95 and p99, with median deltas of **`+34.2 / +58.4 / +103.4 ms`**.
Block-level deltas ranged `+30.9` to `+81.0 ms` at p50, `+49.5` to
`+134.7 ms` at p95, and `+83.8` to `+224.0 ms` at p99.

Two sensitivity checks guard the conclusion against window boundaries and
the preserved interruption:

1. **Strictly same-window blocks only** (Blocks 1, 3 and 4; `n = 3`): the
   medians remain **`+34.2 / +58.4 / +103.4 ms`** (means
   `+38.3 / +59.4 / +128.9 ms`).
2. **Substituting the preserved `win1 C-r2` attempt**
   (`237.5 / 405.9 / 519.7 ms`) for the `win3 C-r2` run
   (`270.9 / 465.3 / 583.7 ms`): Cell C medians remain
   **`230.7 / 388.0 / 507.9 ms`**, and the paired medians remain
   **`+34.2 / +58.4 / +103.4 ms`** (means `+38.7 / +60.7 / +126.1 ms`).

Eight of ten trials matched all six Gate 5 counts to the exact integer. On
`C-r0` and `C-r3`, raw `recipients.jsonl` and [read.go:251](../../internal/f3/read.go#L251)
/ [read.go:286](../../internal/f3/read.go#L286) show that all `200/200` readers
applied the final `seq=750` body via `trigger="recovery"` (triggered on
`senderDone` or piggyback history fetch) and cleanly closed their WebSockets
before the worker finished publishing `seq=750` (`publish_subscriber_sum`:
`149,999` on `C-r0`, `149,975` on `C-r3`, with `750/750` outbox publishes
complete) and/or before the edge finished writing the final hint frame
(`149,908` on `C-r0`, `149,880` on `C-r3`), a clean-shutdown shortfall of
`≤0.08%` (`0.061%` / `0.080%`) while `100%` of bodies (`120,000/120,000`
measure bodies and `150,000/150,000` total trial bodies) were independently
verified. That is a clean-shutdown reader-exit race after recovery, not a
lost message. The preserved `win1 C-r2` attempt completed `120,000/120,000`
bodies (and showed the same recovery-exit pattern at `149,988` frames /
`149,938` hints with `150,000` outbox subscriber deliveries) but lost its
terminal `sample_stop` record to a controller `URLError`, failing
`collector_health` and `run_id_integrity`; it is retained and used in the
sensitivity check, not promoted.

The mechanism table is equally narrow:

| Observation | Cell C | Cell D |
| --- | ---: | ---: |
| Redis cgroup CPU, share of 1 vCPU | `5.0%–6.1%` | `2.2%–2.8%` |
| Redis peak heap | `1.42 MiB` | `1.42–1.44 MiB` |
| Redis outbound | `320.0–321.1 KiB/s` | `45.7–45.8 KiB/s` |
| Top SQL execution, 117 s interior | `17.6–22.1 s` | `5.35–5.90 s` |
| PostgreSQL revalidation SQL mean | `0.036–0.054 ms` | `0.039–0.073 ms` |
| PostgreSQL history SQL mean | `0.111–0.150 ms` | `0.141–0.164 ms` |
| API history handler mean | `37.2–59.7 ms` | `16.6–18.5 ms` |
| Edge revalidation handler mean | `41.4–44.4 ms` | `14.0–16.5 ms` |
| Idle closes per second, API + Edge | `44–47 + 29–30` | `32–35 + 30` |
| Pool wait, API / Edge | `20.6–32.9 / 37.5–39.9 s/s` | `0.29–0.33 / 0.49–0.75 s/s` |
| PostgreSQL system / user CPU | `25.3–28.4 / 18.1–19.6%` | `16.8–17.9 / 9.2–9.9%` |

The Cell C versus D difference is not only fanout. Cell C puts 200 readers
on one conversation row and one lock; Cell D spreads the same offered writes
over eight rooms and 25 readers each. The experiment is an A2 operating
profile at two shapes, not a single-variable causal decomposition. That is
why the paired deltas, not the raw cell gap, carry the claim.

### What F4 will and will not change

F4 is now a falsifiable question rather than a hunch. A3 room-level
aggregation gives one Redis subscription per active conversation per edge
replica. In Cell C that is **200 subscriptions → 1**, and **150,000 broker
frames → 750** per trial. In Cell D it is 200 → 8 subscriptions and about
750 frames total. What does **not** shrink under A3:

- per-hint membership revalidation, still roughly 117,000 edge checks inside
  the 117 s interior window in Cell C;
- authorized history fetches, still roughly 82,000–85,000 API reads;
- stock `MaxIdleConns = 4` pool churn and `MaxOpenConns` queueing;
- the 128-byte payload, fixed schedule, reset, clock discipline and
  `sync_uncertainty_ns` bound.

Gate 5 already encodes the A3 expectation: it counts active rooms rather
than readers for subscriptions, and writes in read rooms rather than
per-reader deliveries for broker frames
([analyze_telemetry.py:2577](../experiments/f3.2/analysis/analyze_telemetry.py#L2577)).
That keeps the conservation contract meaningful when the topology changes.

The F4 hypothesis is therefore direct: **if broker fanout is on the
critical path, A3 should reduce Cell C latency, especially the p99, and
shrink the C − D gap; if pool queueing and per-hint revalidation dominate,
latency should stay nearly flat despite a 200× reduction in broker frames.**
A flat p99 with 200× fewer frames is a positive result: it locates the
limit. A large drop would show that broker work mattered more than the
handler means suggested. Either outcome is admissible, provided F4 keeps
the A2 control, the pinned binary, the same resources, the paired blocks
and the same clock.

What F4 must not do is silently "fix" the pool while changing the
subscription topology. `MaxIdleConns` tuning is a separate experiment with
its own trade-offs — more resident connections, more PostgreSQL backends,
different memory and fork behavior. Changing it inside the A3 comparison
would answer a different question.

## Reading the code

Follow one write from the lab API to a reader's applied body, then follow
the evidence that proves it. Every link is pinned to the revision named in
the header.

| Stage | Read | What to verify |
| --- | --- | --- |
| Lab topology and firewall | [freestyle.py:29](../../scripts/f3.2/freestyle.py#L29), [freestyle.py:154](../../scripts/f3.2/freestyle.py#L154), [freestyle.py:182](../../scripts/f3.2/freestyle.py#L182) | Exactly five VPC rules; the public firewall admits only 80, 443 and 53; the managed TLS route targets the API guest's proxy port. |
| Strict broker and telemetry credentials | [compose.redis.yaml:29](../../deployments/cluster/compose.redis.yaml#L29), [compose.redis.yaml:30](../../deployments/cluster/compose.redis.yaml#L30), [compose.redis.yaml:52](../../deployments/cluster/compose.redis.yaml#L52), [init-telemetry.sh:21](../../deployments/cluster/init-telemetry.sh#L21) | Redis is capped at one vCPU and 2 GiB; `monitor` can only ping, read INFO and query PUBSUB NUMSUB; PostgreSQL telemetry is read-only by default. |
| API commit and outbox | [messages.go:31](../../internal/storage/messages.go#L31), [messages.go:42](../../internal/storage/messages.go#L42), [messages.go:48](../../internal/storage/messages.go#L48), [messages.go:72](../../internal/storage/messages.go#L72) | The room row is locked, membership is checked in a fresh snapshot, and the message plus outbox row commit atomically. |
| Outbox claim, publish, mark | [worker.go:194](../../internal/outbox/worker.go#L194), [worker.go:235](../../internal/outbox/worker.go#L235), [worker.go:263](../../internal/outbox/worker.go#L263), [worker.go:279](../../internal/outbox/worker.go#L279) | Claim is one leased row; publish is separate from mark; a crash between them can duplicate a hint but not a body. |
| Edge admission and revalidation | [session.go:172](../../internal/edge/session.go#L172), [session.go:201](../../internal/edge/session.go#L201), [session.go:214](../../internal/edge/session.go#L214), [session.go:232](../../internal/edge/session.go#L232), [session.go:528](../../internal/edge/session.go#L528), [session.go:610](../../internal/edge/session.go#L610) | Two membership checks straddle SUBSCRIBE; every queued hint is released only after a fresh revalidation; a failed check closes the socket rather than writing the frame. |
| Ingress classification | [main.go:284](../../deployments/cluster/proxy/main.go#L284), [main.go:352](../../deployments/cluster/proxy/main.go#L352), [main.go:369](../../deployments/cluster/proxy/main.go#L369) | Only `/v1/ws` and clean `/v1/` paths are forwarded; `/` is a local 404, which is why `probe-generator` can test the public edge without touching the measured route. |
| One-clock send and apply | [clock_linux.go:21](../../internal/f3/clock_linux.go#L21), [send.go:183](../../internal/f3/send.go#L183), [read.go:420](../../internal/f3/read.go#L420), [read.go:436](../../internal/f3/read.go#L436) | Due time and applied time share `CLOCK_MONOTONIC`; the reader advances only `seq == cursor + 1` and stamps the application after digesting the body. |
| Room check before fetch | [read.go:201](../../internal/f3/read.go#L201), [trial.go:25](../../internal/f3/trial.go#L25), [trial.go:131](../../internal/f3/trial.go#L131) | A trial hint carries `conversation_id`; a cross-room hint is invalid before any fetch. The sender and all readers live in one trial process with one absolute cutoff. |
| Canonical audit after the run | [trial.py:169](../../scripts/f3.2/trial.py#L169), [trial.py:301](../../scripts/f3.2/trial.py#L301), [trial.py:312](../../scripts/f3.2/trial.py#L312), [trial.py:374](../../scripts/f3.2/trial.py#L374) | Preparation mints the room roster; the post-run audit walks each room as the sender, rejects gaps, and writes message IDs and digests independently of the ACK stream. |
| Clock and telemetry launch | [cluster.py:555](../../scripts/f3.2/cluster.py#L555), [cluster.py:601](../../scripts/f3.2/cluster.py#L601), [collector.py:680](../../scripts/f3.2/telemetry/collector.py#L680) | Four probes select the tightest RTT; each role gets a clock-domain label and an explicit `sync_uncertainty_ns`; time and wall clocks are recorded separately. |
| Least-privilege collectors | [collector.py:311](../../scripts/f3.2/telemetry/collector.py#L311), [services.py:350](../../scripts/f3.2/telemetry/services.py#L350), [services.py:812](../../scripts/f3.2/telemetry/services.py#L812) | Credentials are loaded from role-local files; the PostgreSQL session is forced read-only with a statement timeout; Redis is read with `INFO` and `PUBSUB NUMSUB` only. |
| External and internal probes | [probe.py:268](../../scripts/f3.2/telemetry/probe.py#L268), [probe.py:387](../../scripts/f3.2/telemetry/probe.py#L387), [probe.py:417](../../scripts/f3.2/telemetry/probe.py#L417), [probe.py:432](../../scripts/f3.2/telemetry/probe.py#L432) | `--allow-status 404` makes the static path probe a success; DNS, TCP, TLS and HTTP phases are timed separately on one monotonic clock. |
| Align windows and rates | [analyze_telemetry.py:498](../experiments/f3.2/analysis/analyze_telemetry.py#L498), [analyze_telemetry.py:592](../experiments/f3.2/analysis/analyze_telemetry.py#L592), [analyze_telemetry.py:621](../experiments/f3.2/analysis/analyze_telemetry.py#L621) | The generator maps its own anchors; the per-role `delta` includes both sides' uncertainty and drift; interior samples exclude the boundary bands. |
| Pool and conservation metrics | [analyze_telemetry.py:1405](../experiments/f3.2/analysis/analyze_telemetry.py#L1405), [analyze_telemetry.py:2547](../experiments/f3.2/analysis/analyze_telemetry.py#L2547) | `messaging_db_pool_*` becomes `engine.<role>.db_pool` with `rate_per_s`; Gate 5 reads outer-window boundaries and compares six independent quantities. |
| Correctness and qualification | [analyze.py:1468](../experiments/f3.2/analysis/analyze.py#L1468), [analyze.py:1735](../experiments/f3.2/analysis/analyze.py#L1735), [analyze.py:1932](../experiments/f3.2/analysis/analyze.py#L1932), [analyze.py:2948](../experiments/f3.2/analysis/analyze.py#L2948) | Canonical and recipient keys include the room; body identity is a digest comparison; a clean trial becomes `candidate`, never `accepted`. |
| Cell aggregation | [aggregate_trials.py:417](../experiments/f3.2/analysis/aggregate_trials.py#L417), [aggregate_trials.py:540](../experiments/f3.2/analysis/aggregate_trials.py#L540), [aggregate_trials.py:625](../experiments/f3.2/analysis/aggregate_trials.py#L625) | The cell reads each trial's nearest-rank percentiles; it never pools recipients; acceptance requires an owner `approval.json` separate from the analysis. |
| Python client catch-up | [messaging.py:894](../../sdk/python/messaging.py#L894), [messaging.py:920](../../sdk/python/messaging.py#L920), [messaging.py:982](../../sdk/python/messaging.py#L982), [messaging.py:1044](../../sdk/python/messaging.py#L1044) | A hint only raises the high-water mark; `catch_up` pages history; only `seq == cursor + 1` is applied; a sender ACK for a later sequence is buffered, never jumped. |

The production `messaging` binary does not import `internal/f3`; the harness
is a client, not an engine path. The only runtime observability change is
the metrics surface and the read-only telemetry roles. The wire contract,
schema and delivery semantics are unchanged from F2.2.

## Local drills

These drills run against the disposable Compose lab. They are functional
and diagnostic, not measurements.

1. **Reconcile the two room shapes.** Run
   `make prepare && make f3load && scripts/f3.2/verify_functional.sh`.
   The script creates a fresh project, runs eight readers in Cell C and
   Cell D, seals each run, and verifies its checksums
   ([verify_functional.sh:47](../../scripts/f3.2/verify_functional.sh#L47)).
   Locate `raw/writes.jsonl`, `raw/recipients.jsonl` and
   `raw/canonical.jsonl` under
   `.local/f3.2/<project>/runs/f3.2-<project>-{C,D}/`. In Cell D, count
   distinct `(room_id, seq)` pairs with `seq = 1`; there should be eight.
   In Cell C there should be one. Then pair offers by `offer_index` across C
   and D and compare `body_sha256`: the body is the same even though the
   room and sequence differ. Explain why a sequence-only join would lose
   seven rooms and most of the recipient roster.

2. **Tamper with a sealed functional run.** Copy one of the Cell C runs
   from drill 1 to `/tmp/opencode/f32-tamper`, make it writable, and change
   one hex digit in the first recipient's `body_sha256`. Run
   `sha256sum -c checksums.sha256` in the copy: the changed file must fail.
   Then run
   `python3 -B docs/experiments/f3.2/analysis/analyze.py --run-dir /tmp/opencode/f32-tamper --out /tmp/opencode/f32-tamper-analysis --quiet`
   and inspect `summary.json`. The analyzer does not trust the checksum
   file; it compares the recipient digest to the canonical digest and
   records `body_mismatch` ([analyze.py:1932](../experiments/f3.2/analysis/analyze.py#L1932)).
   Repeat by deleting one recipient line and confirm `missing`. Never edit
   the original run.

3. **Rehearse Gate 5 and the database reset without cloud quota.** With
   the `make prepare` and `make f3load` prerequisites from drill 1 already
   built, run `deployments/cluster/loopback_smoke.sh`. It starts real PostgreSQL,
   Redis, API, worker, edge and proxy processes, runs a Gate 5 Cell C trial,
   then drops the database volume, reruns the migration, restarts the roles
   and runs a Gate 5 Cell D trial
   ([loopback_smoke.sh:262](../../deployments/cluster/loopback_smoke.sh#L262),
   [loopback_smoke.sh:264](../../deployments/cluster/loopback_smoke.sh#L264)).
   Inspect the printed verdicts and the run's
   `analysis/gate5_reconciliation.json`. Explain why the second trial can
   only be valid if the first trial's pool connections were destroyed with
   the roles, and why the reset recreates API, worker and edge rather than
   only the database ([cluster.py:778](../../scripts/f3.2/cluster.py#L778)).

4. **Watch `sql.DBStats` churn.** The cheapest version reads the archived
   Cell C analysis:
   `jq '.engine.api.db_pool.max_idle_closed_total.rate_per_s, .engine.edge.db_pool.max_idle_closed_total.rate_per_s' docs/experiments/f3.2/baseline/analysis/C-r0-s3001/telemetry_summary.json`
   → `46.5` and `29.7`. Compare
   `.engine.api.db_pool.wait_seconds_total.rate_per_s` (`21.6`) and the
   edge value (`39.1`) with the raw SQL means in the same trial. For a live
   look, run `make up`, read
   `curl -s http://127.0.0.1:18094/metrics | grep '^messaging_db_pool_'`,
   run `make smoke`, and read it again. Subtract the two counters. A tiny
   local smoke may show few or zero closes because it never keeps more than
   four connections idle at once; the archived 200-reader cell makes the
   churn visible. Explain why `MaxIdleClosed` is a counter and why a single
   absolute value is not a rate.

## Supervisor walkthrough

1. **What exactly is stamped on the one clock, and what is deliberately
   excluded?** The scheduled due time and the moment a reader has verified
   and applied one contiguous canonical body are both `CLOCK_MONOTONIC` in
   the generator process. The interval includes ingress, commit, outbox,
   Redis, edge and history fetch. It excludes the worker's wall-clock
   publish time and the edge's host revalidation time; those are diagnostic
   witnesses with their own clock domains.

2. **Gate 5 is missing one frame (or up to 120 WS hints) on `C-r0`/`C-r3`,
   yet all `120,000/120,000` measure bodies and `150,000/150,000` total
   bodies are verified. How is that not a lost message?** In `C-r0` and
   `C-r3`, raw telemetry shows `messaging_outbox_published_total` already at
   `750/750` and active connections flat at `0` across 4–5 trailing scrapes —
   so it is **not** a 1 s scrape-boundary lag. Instead, `raw/recipients.jsonl`
   and [read.go:251](../../internal/f3/read.go#L251) /
   [read.go:286](../../internal/f3/read.go#L286) prove that all `200/200`
   readers applied `seq=750` via `trigger="recovery"` (after `senderDone` /
   piggyback history fetch) and cleanly closed their WebSockets before the
   worker published `seq=750` (`1` unsubscribed early on `C-r0` → `149,999`
   `publish_subscriber_sum`; `25` on `C-r3` → `149,975`) and/or before the
   edge finished writing the final hint frame (`149,908` / `149,880`,
   `≤0.08%`). Because body completeness is verified independently by the
   post-run canonical audit, a genuinely lost body would fail the trial.

3. **Why does closing idle connections burn kernel CPU, and why not just
   raise `MaxIdleConns`?** Each closed connection ends a PostgreSQL backend
   process; the next demand forks a new one. That is kernel work — process
   creation, address-space setup and teardown — which shows up as system
   CPU above user CPU even though each SQL statement is sub-millisecond.
   Raising `MaxIdleConns` may help, but it changes resident connections,
   backend count, memory and fork behavior at the same time. F3.2 froze
   stock pools so the A2 baseline is a clean control; F4 must not smuggle a
   pool tuning experiment into the A3 comparison.

4. **What did `probe-generator` actually establish at 08:00 UTC?** It sent
   `GET /` to the managed TLS endpoint and accepted `404`. The proxy
   answers `/` locally and never forwards it, so the probe measured DNS,
   TCP, TLS and HTTP TTFB on the public edge without adding load to the API
   or the measured route. The 547.5 ms HTTP and 372.3 ms TLS peaks coincided
   with the `overhead-on` tail while client CPU and server histograms were
   flat. Without that probe, the collector would have been blamed for an
   external ingress episode.

5. **Why do Blocks 0 and 2 cross windows, and does the conclusion depend on
   them?** Window 1 completed all 10 scheduled trial attempts in `3,101 s`
   (well within its `4,500 s` cap), so the window did not run out of time.
   Blocks 0 and 2 crossed windows specifically because `win1 D-r0` failed
   workstation `prepare` (`URLError`, zero load), `win1 C-r2` hit a
   controller `stop_observers` `URLError` on `postgres` (missing
   `sample_stop`), and `win2 C-r2` failed `prepare` (`URLError`, zero load),
   requiring clean re-execution of those two failed slots in `win2` and
   `win3` while preserving all three prior attempts and never re-running any
   passing trial. The archived sensitivity check restricts to Blocks 1, 3 and 4,
   which are same-window, and the medians remain
   `+34.2 / +58.4 / +103.4 ms`. Substituting the preserved `win1 C-r2` for
   the `win3 C-r2` run also leaves the cell and paired medians unchanged.
   The point is that the result is unchanged under both restrictions;
   the restricted subset is reported with the archive, not selected after
   the fact to rescue a conclusion.

6. **Why does `aggregate_trials.py` never pool recipients?** The independent
   unit is the trial, because each trial has its own reset, seed, room
   roster and provider window. Pooling the 675,000 measure bodies would treat
   correlated observations as independent and make the tail look more
   precise than the design supports. The cell
   reports the median and spread of five per-trial nearest-rank
   percentiles; the variation is part of the result.

7. **What will A3 change in F4, and what will it not?** A3 changes the
   subscription topology: one Redis subscription per active conversation
   per edge replica, so Cell C goes from 200 subscriptions and 150,000
   broker frames to 1 subscription and 750 frames. It does not change
   per-hint membership revalidation, authorized history fetches, the stock
   `MaxIdleConns = 4` pools, the payload, the schedule, the reset or the
   clock. If latency barely moves, the broker was not the line; if it
   moves, the paired deltas tell us how much of the hot-room penalty was
   fanout.

8. **What is the difference between verification and owner acceptance?**
   Verification is the reproducible evidence: sealed runs, checksums,
   candidate qualification, telemetry and Gate 5. Acceptance is a separate
   owner act recorded in `approval.json`, referencing the qualification and
   criteria SHA-256. Analysis never accepts a trial
   ([aggregate_trials.py:540](../experiments/f3.2/analysis/aggregate_trials.py#L540));
   merge to `main`, the `f3.2-verified` tag, push/publication and any F4
   start are further separate authorizations. A green analyzer run is not
   an accepted milestone.

## Limits and status

F3.2 is five disposable Freestyle guests in one provider, one API, one
worker, one edge, one PostgreSQL and one Redis. It uses synthetic identities
and 128-byte bodies, a managed TLS ingress, private VPC TCP, and 200
synthetic readers on one Linux generator. It does not cover Core
integration, a mobile client, multiple edge replicas, broker partitions,
database failover, issuer outage, crash matrices or WAN paths. The
cross-host samples are bounded by four empirical probes per guest, not by a
disciplined NTP deployment; the chapter never subtracts host time from the
end-to-end interval. Cell C and Cell D differ in fanout, room count and lock
contention, so their raw gap is an operating-profile contrast, not a
single-variable causal estimate.

The baseline is a **candidate**: ten valid `accepted_candidate` trials,
`675,000/675,000` measure bodies, `5/5` paired blocks with C slower than D,
and three preserved prior attempts. Owner `approval.json` records do not
exist, so both cells' `acceptance.json` are `false`. The remaining gates
are a clean-tree `make check` and `make verify` at the exact committed SHA,
a fresh independent cross-family audit of claims against code and raw
evidence, and explicit owner milestone acceptance. Merge, the
`f3.2-verified` tag, push/publication and F4 each require their own
authorization. No F4 run is part of this evidence.

**Read next:** the [F3.2 evidence](../engineering/evidence/F3.2.md), the
[baseline archive](../experiments/f3.2/baseline/README.md), the
[F3.2 handoff](../handoff/F3.2.md), the
[distributed-latency blog](../blogs/distributed-body-latency.md), and the
[living report](../reports/standalone-messaging.md).
