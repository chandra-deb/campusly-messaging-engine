# F3.2 distributed A2 laboratory

**Candidate baseline complete, pending owner acceptance.** Distributed qualification, the 13-trial pilot ladder, the owner-approved frozen manifest and the 10-trial `accepted_candidate` baseline are complete; the baseline is archived under [`baseline/`](baseline/) at commit `b483dea852fa6b1dab397e9ea34701417b3cf745`. The ten trials (5 Cell C + 5 Cell D) are `qualification_status=candidate`, `eligible_for_owner_approval=true`, `telemetry=pass` (`7/7`, strict Redis `1.0 vCPU / 2 GiB` cap), with zero skipped offers, zero missing or mismatched bodies and zero slow-consumer closes. Analysis never marks a trial accepted: both cell `acceptance.json` files record `accepted: false` solely because owner `approval.json` records have not been issued. **No F3.2 result is owner-accepted, merged or tagged.** Frozen specification: [`manifest.json`](manifest.json). Qualification and pilot ladder: [`qualification/20261207-pilot-ladder/`](qualification/20261207-pilot-ladder/). Baseline evidence: [`baseline/`](baseline/) ([`README.md`](baseline/README.md), [`summary.json`](baseline/summary.json)).

The source baseline is `f1d4cad43eda56a46ac966b6291973088701e58b`,
which includes the immutable `f3.1-audited` baseline, its post-audit validation
and the owner acceptance record. The F3.2 execution revision is
`bfd1ea3239fc6622857190c890fd0010e1f39550`; owner acceptance and F4 readiness
remain pending.

## Architecture and qualification

```mermaid
flowchart LR
    G["Linux generator<br/>one monotonic clock"] -->|"HTTPS / WSS"| I["Lab TLS ingress"]
    I --> P["API host<br/>client routes only"]
    P --> A["Go API"]
    P -->|"private WS"| E["Go edge"]
    A -->|"private TCP"| D["Dedicated PostgreSQL"]
    W["Outbox worker on API host"] -->|"lease and mark"| D
    W -->|"private PUBLISH"| R["Dedicated Redis"]
    R -->|"one subscription per ready socket"| E
    E -->|"membership checks"| D
    C["Private telemetry"] -.-> A & W & E & D & R
```

Use Freestyle Free for five disposable guests, subject to qualification.
The service VPC carries database, broker and edge ingress traffic. Bind
PostgreSQL and Redis to private IPv4 and allow only the application roles
that require their ports. Expose HTTPS and WSS on a disposable
`style.dev` hostname. Firewall rules and ingress routing are separate
controls. Keep metrics, health and readiness on administrative paths.
The generator reaches the same TLS ingress as an external client and has
no reason to reach the database or broker.

| Guest | Proposed VM | Service allocation to verify |
| --- | --- | --- |
| API and worker | Ubuntu Small, 2 vCPU / 4 GiB | One API, one worker, one ingress proxy sharing the VM |
| Edge | Ubuntu Small, 2 vCPU / 4 GiB | One A2 edge |
| PostgreSQL | Ubuntu, 4 vCPU / 8 GiB | One database, durable volume |
| Redis | Ubuntu Small, 2 vCPU / 4 GiB | One broker capped at 1 vCPU / 2 GiB |
| Primary generator | Ubuntu Small, 2 vCPU / 4 GiB | One Linux generator, all primary readers |

Freestyle documents 200 vCPU-hours, 400 GiB-hours of memory, 60,000 storage
GiB-hours and 50 GB of datacenter-boundary transfer as hard monthly Free-plan
allowances. All five running guests reserve 12 vCPU and 24 GiB, for a theoretical
16.7 full-cluster hours on an unused allowance. Subtract existing usage,
provisioning, export and retries. Record observed counters and use provider
run-time/lifetime limits on disposable resources. Ubuntu Small replaces the
proposed 1-vCPU Redis guest because the documented BusyBox 1-vCPU base has
128 MiB and lacks the tooling for the pinned Redis stack. CPU quota accounting
must distinguish the Redis limit from the guest allocation. [Freestyle pricing
and limits](https://www.freestyle.sh/docs/vms/pricing-and-limits) ·
[Base snapshots](https://www.freestyle.sh/docs/vms/base-snapshots) ·
[VPCs](https://www.freestyle.sh/docs/vms/network/vpcs) ·
[Firewall](https://www.freestyle.sh/docs/vms/network/firewall) ·
[VM domains](https://www.freestyle.sh/docs/vms/domains)

The owner reports a Tier 1 or Tier 2 Daytona organization. The published
network policy restricts both tiers at organization level. Default to the
Freestyle generator unless already entitled Daytona access passes HTTPS and
WSS to this exact lab, qualifies for zero paid usage, and meets the same
variance bounds. E2B Hobby lists paid-usage exposure in its terms and limits
continuous runtime to an hour. Use E2B only for a discrete supplementary
verification with a confirmed free balance and payment guard. InstaBox Free
is suited to analysis, a functional replay or controller work in short blocks.
Keep any other provider’s observations in a distinct series. [Daytona network
limits](https://www.daytona.io/docs/network-limits/) · [Daytona
billing](https://www.daytona.io/docs/billing/) · [E2B billing and
limits](https://docs.e2b.dev/billing) · [E2B terms](https://e2b.dev/terms) ·
[InstaBox limits](https://instabox.sh/docs/account/limits)

### Gate before a baseline attempt

1. Inventory Free plan usage and entitlement. Record provider API and
   software versions, resolved image and binary hashes, guest topology,
   allocations, regions where available, storage and effective Linux
   cgroups. Test restart persistence on the PostgreSQL data mount using a
   committed synthetic message. Record the DB settings that determine crash
   durability. Start from an empty disposable database for trials and retain
   the migration transcript.
2. Repeat the existing host gate on all Linux guests. Set RAM/disk floors
   per effective role and probe fsync on the PostgreSQL data mount. Apply
   Docker checks to Compose hosts. Sample CPU quota/affinity, throttling,
   steal, pressure, idle activity, swap and FD limits. Record the whole
   observed idle window and reserve background contention cases as failed
   qualification attempts.
3. Verify approved private TCP paths from API and edge to PostgreSQL and
   from worker and edge to Redis, and the proxy path to the edge. Confirm
   unintended roles and external clients cannot reach the data ports. Probe
   permitted paths repeatedly for RTT and variability. Report ICMP loss
   separately when ICMP is enabled. For TCP, distinguish connect failures or
   retransmissions from packet loss inferred by another method.
4. Measure DNS, TCP connect, vanilla certificate-verified TLS, HTTP
   request/response and WSS upgrade/ready from the generator. Capture idle
   and in-trial path conditions with timestamps. Include timeouts and
   recorded reconnects. Test WSS pings through managed ingress for longer
   than a trial. Record client and service process restarts, local FD and
   headroom and external/guest NIC counters. Keep source/destination IPs
   and provider identifiers out of public run artifacts.
5. Run three steady reader sessions, send two unique messages in one room
   and reconcile two successful publishes, three active subscriptions and
   six incoming Redis message frames at the edge. Check WS writes and
   canonical bodies separately. Validate the same body identity oracle
   in eight rooms with colliding room sequences. Measure observer
   overhead with short collector-on/off blocks under the same workload.

## Pilot and freeze

Start the paired workloads at 50 readers and 5 sends/s. That is 250
expected hot-room deliveries/s and an average near 31/s in balanced rooms.
The latter varies with the actual number of readers in the offered room.
Use that exact room roster in analysis. Escalate only after the previous
step is healthy, for example 50/10 followed by 100/5 to distinguish effects
of increasing write rate and connection count. A candidate with 100 or
200 readers uses managed invitations during setup, which keeps existing
membership policy and avoids the 64 initial-member provisioning cap. The
trial registers no background parity streams. Use short separate
functional parity checks before the benchmark and disclose that the
accepted F3.1 cells carried five extra sessions.

Freeze 128-byte synthetic payload generation, one independent open-loop
aggregate stream, deterministic balanced assignment and per-room recipient
rosters. A candidate starts at 30 s warmup, 120 s measure and 10 s drain.
Use a global in-flight cap and exercise its headroom in pilots. If
per-window validity is fragile, choose the lower jointly sustainable
workload and preserve the invalid attempt. Measure drain sufficiency from
time to the last contiguous body and record fallback fetches. Bodies
applied after the frozen cutoff remain late. A post-window audit fetch
checks canonical writes independently of successful sender ACKs.

Define validity by measured offers, complete receipts, collector
coverage, process lifecycle, generator backlog/CPU, node and cgroup
saturation, queue, outbox and network conditions. Freeze concrete
thresholds using qualification and pilots, including allocation-normalized
CPU, lag and skip limits, observed-duration coverage and a strictly
positive network sampling floor. Preserve measurements from invalid
attempts alongside the classification. Analyze the measured cohort
`[warmup_end, measure_end)` by scheduled time and report correct bodies
applied by cutoff. Report bodies applied within the time window
separately from retrospective completion of the scheduled cohort.

Each repetition resets the disposable messaging database and Redis to
the same starting state, then provisions the synthetic rooms, ramps
admissions in a fixed order and waits for all readers. Record counts,
outbox backlog, pool settings, and cache warmup. Use five independently
seeded randomized paired blocks provisionally. Use one seed per C/D pair
to align offers, with balanced room routing independently defined. Record
run order and any provider reallocation. Leave the accepted manifest
pending until the owner sees qualification findings and pilot evidence.

### Timing and interpretation

Scheduled send and successful contiguous application share one Linux
monotonic clock. An ACK can arrive after a hint. A history fetch can apply
more than the message whose hint triggered it. Keep each request and its
applied interval, so any piggybacked message carries no attributed hint
time. Correlate via synthetic room, message, recipient, event and sequence
identifiers. Cross-VM resource samples carry a host clock domain and
monotonic/wall anchors with synchronization uncertainty. Align windows
only within that uncertainty, and exclude ambiguous interval boundaries
from precise rate attribution. Report service-local durations separately.
Preserve end-to-end latency without WAN subtraction or percentile arithmetic.

Report each valid trial’s p50, p95 and p99 with denominators, its
slowest-recipient-per-message tail where identifiable, and its completion,
recovery and late counts. Display between-trial variation. Use trials
as the independent unit and show paired deltas in F4. F3.2 is an A2
operating profile at two workload shapes. Cell C versus D changes
fanout and conversation-lock contention. F4 estimates aggregation by
rerunning A2 and A3 within each frozen cell using a single binary and
strict membership checks.

## Runner entry points

`scripts/f3.2/trial.py prepare` creates managed lab rooms using the initial
sender as manager, admits synthetic readers via invitations and splits the
private load config from the evidence directory. Run `--help` for argument
names. The controller's signing key stays on the controller. Transfer
only the public run directory, the compiled client and the owner-only
short-lived client config to the generator. The server receives only
the verification key.

`trial.py run` invokes `f3load trial` and independently walks each room’s
authorized canonical history after the client exits. Cross-check its
message IDs and exact body digests against the scheduled writes and
reported recipients. An invocation can fail and still leave useful raw
evidence. Collect all logs and telemetry before using `trial.py seal`;
the checksum file is exclusive. Keep config and service credentials
outside the run directory and redact diagnostics before archiving.
