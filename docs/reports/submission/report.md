---
title: Decoupling Durable Authority from Live Delivery: Design and Evaluation of a Distributed Messaging Engine
course: Introduction to Cloud Computing
school: School of Computer Science (CIE)
major: Computer Science and Technology
year: 2023
class: 1
student_name: Barmon Chandra Deb
student_id: 202353080101
date: 7th December 2026
---

# Abstract

Messaging systems conflate two decisions that fail differently: who may durably commit a message, and how a live client learns that a message exists. This report separates them in a standalone engine that owns PostgreSQL as its authority, verifies signed credentials locally, and commits each message with a pending outbox event under an explicit `READ COMMITTED` lock order. A separate worker leases the event with `FOR UPDATE SKIP LOCKED`, publishes a seven-field metadata hint to ephemeral Redis 8.6.1 Pub/Sub, and marks PostgreSQL only after the broker accepts; a read-only WebSocket edge revalidates membership before every hint write. The reference client is pure-stdlib Python. Verification covers 64 static checks, race-enabled tests over eleven Go packages and the ingress proxy, 63 SDK tests, 178 analysis and telemetry tests, three smoke passes and 67 real-service integration tests in 215.222 s. A single-host study measures complete-body baselines at 20 readers, 10 sends/s (245.1 / 490.5 / 619.3 ms, 118,600 bodies) and at 20 sends/s on two cores (186.9 / 383.7 / 474.4 ms, 238,840 bodies), preserving a saturated one-core pilot as invalid. A five-VM cloud baseline completes 675,000 / 675,000 bodies with zero skips, mismatches or slow-consumer closes; the hot room is slower than eight balanced rooms by +34.2 / +58.4 / +103.4 ms. The central result is bottleneck migration: Redis stays below 6.1% of one vCPU and SQL at most 4.8% of four vCPUs (3.8%–4.7% rounded), while stock Go `MaxIdleConns=4` churn imposes 62–76 idle closes per second and inflates handler time 300×–1,150×. Connection-pool policy, not the broker, is the binding constraint.

**Key Words:** cloud-native messaging; durable authority; transactional outbox; ephemeral publish/subscribe; WebSocket edge; tail latency; connection-pool churn; experimental reproducibility

# 1. Introduction

## 1.1 Problem Context and Motivation

Cloud applications rarely fail uniformly. A business service may be upgraded, rate-limited or unavailable while the conversation history it depends on remains intact, and a mobile client may hold a socket open long after its access has been revoked. Treating messaging as a side effect of the business application therefore makes the failure boundary difficult to reason about: it is unclear whether a send was committed, whether a recipient was authorized at the moment of delivery, and which component must be restored first. Treating the message broker as the authority creates a second problem. Brokers excel at buffering and fan-out, but durable membership, idempotent replay and canonical ordering belong with the relational state that already governs them [2], [11].

This report studies an intermediate design. A standalone engine owns PostgreSQL as the sole source of truth, authenticates every request with a locally verified signed credential, and separates three runtime roles: an HTTP API that commits writes and serves history, a worker that hands committed events to an ephemeral broker, and a read-only WebSocket edge that wakes authorized readers. The broker is deliberately not a log. It carries a metadata hint, may drop it, and never becomes a second database. The architecture is cloud-native in the narrow sense that each role has its own process, resource envelope, credential and failure mode [15].

The empirical question follows from that split. Once a hint exists, a reader still has to fetch the complete body, and the time that matters is scheduled send to applied body, not hint latency. Measuring that interval in a multi-tenant cloud exposes queueing, connection churn and cross-host clock hazards that a single-process benchmark hides. The study therefore combines an invariant-level verification pyramid with two calibrated experiments: a controlled single-host study that locates the first resource limit, and a five-VM distributed baseline that tests whether the same architecture survives real network separation and a strict broker resource cap [1], [14].

## 1.2 Research Questions and Contributions

The report answers four questions. First, can durable messaging authority be separated from live delivery without making the broker a second source of truth? Second, does an explicit two-statement lock order preserve authorization under concurrent removal, and can admission and revocation be expressed as checkable invariants rather than conventions? Third, what limits complete-body latency at moderate fan-out, and does that limit move when the service is distributed across five virtual machines? Fourth, which claims remain unsupported by the evidence, and what experiment would falsify the proposed mechanism?

The contributions are fourfold. (i) A three-role architecture and consistency protocol in which message, sequence and outbox row commit atomically, lease claiming is token-fenced, and the edge revalidates membership before every write. (ii) A verification pyramid that exercises the invariants against real PostgreSQL, Redis and WebSocket connections rather than mocks, with a reproducible artifact inventory. (iii) A two-cell single-host calibration that reports a stable one-core baseline, a two-core sensitivity point, and an explicitly invalid saturated pilot, together with an honest instrumentation erratum for a batch-trigger diagnostic. (iv) An owner-accepted five-VM baseline of 675,000 verified recipient bodies, five paired hot-room versus balanced-room blocks, and a mechanism-level explanation of bottleneck migration driven by stock Go connection-pool churn. The report does not claim production capacity, a broker comparison, a single-variable causal effect of fan-out, or Core adapter integration. All source code, verification suites, and archived experiment records are publicly available at https://github.com/chandra-deb/campusly-messaging-engine.

## 1.3 Report Organization

Section 2 presents related work, the architecture and trust model, the consistency protocol with two code listings, and the formal measurement notation. Section 3 describes the verification pyramid, the five-VM laboratory, clock and telemetry discipline, and the reproducible captures. Section 4 reports the single-host operating points, the qualification ladder and ingress isolation, the paired distributed baseline, and the bottleneck analysis. Section 5 discusses architectural implications, threats to validity and three falsifiable follow-up experiments. Section 6 concludes and inventories the reproducibility artifacts.

# 2. Background, Architecture, and Consistency Protocol

## 2.1 Cloud-Native Messaging Decoupling and Related Work

Log-based brokers such as Kafka order records within partitions, retain them for configurable periods, and let consumers own offsets [12]. That model is appropriate when replay, stream processing and sustained throughput dominate. It is a poor fit when the canonical record must remain a relational row whose transaction also decides membership and idempotency. The transactional-outbox pattern instead writes an event beside the business row and relays it afterwards, accepting at-least-once delivery [10]. This study adopts that pattern but makes the relay's lease a visible database state with an expiry, a fencing token and a zero-subscriber completion rule.

Microservice literature emphasizes independent deployability and explicit boundaries [13], while twelve-factor guidance treats backing services as attached resources [15]. The architecture follows both, but adds a stricter rule: the API process has no broker client at all, so a broker outage cannot affect commits or history. Distributed-transaction work explains why an exactly-once commit spanning a database and a broker is not available without cooperation [11]; the design therefore promises at-least-once hints and canonical recovery through history. Tail-latency research shows that mean throughput hides queueing at high percentiles [1], and datacenter studies show that multi-tenant infrastructure adds variance that a single host cannot reproduce [14]. Table 1 positions the study against these lines of work.

**Table 1**
*Positioning of this study relative to representative cloud messaging and distributed systems literature.*

| Area | Representative Prior Focus | This Study |
| --- | --- | --- |
| Log-based brokers | Partitioned retention, replay, consumer offsets, throughput [12] | Ephemeral metadata hints; PostgreSQL retains canonical history |
| Microservice decoupling | Independent deployment, API boundaries, attached resources [13], [15] | Three process roles with separate credentials and failure modes |
| Transactional outbox | Atomic write plus relay; at-least-once publication [10] | Token-fenced lease, expiry-based reclaim, zero-subscriber completion |
| Distributed transactions | Sagas, idempotency, limits of exactly-once across resources [11] | Single-writer authority; no distributed transaction across DB and broker |
| Tail latency | Queueing and variance at high percentiles [1] | Complete-body endpoint, paired blocks, one monotonic client clock |
| Cloud infrastructure | Multi-tenant variance and datacenter cost structure [14] | Five-VM baseline with a strict broker cap and external ingress probes |

## 2.2 Decoupled Three-Role Architecture and Trust Model

Figure 1 shows the deployed topology. A client sends an HTTP request to the API, which owns the only write path to PostgreSQL. The API commits the message, the conversation sequence and the outbox row in one transaction. A worker, running as a separate subcommand of the same binary, claims one unpublished row, publishes a hint to Redis, and marks the row published. The edge subscribes to Redis with a read-only identity, admits one authenticated conversation per socket, and writes hint frames. Readers then fetch canonical history from the API. No component other than the API can mutate message or conversation state, only the API and worker can touch the outbox, and the edge cannot write at all.

The trust boundary is local. Each deployment binds one issuer and one application; a compact JWS is verified against configured public keys with an exact issuer, a single audience, a bounded five-second clock-skew leeway and a ten-minute maximum lifetime [7]. Scopes are separate words, and service-only operations such as provisioning and member management are denied to human and agent principals even when a token carries the scope. A service that provisions or invites never becomes a member by doing so, and gains no read or send authority. A listed public room still requires current membership for history and send. Compromise of the issuer or an overprivileged provisioner is outside the guarantee, as is access retained by a disabled upstream account until token expiry.

The WebSocket path repeats verification rather than trusting the HTTP session. The credential travels in a first text frame of at most 4096 bytes within five seconds, never in a URL; query strings and authorization headers are rejected before upgrade. Expiry uses the same five-second grace as HTTP. The edge holds a read-only Redis ACL identity, one subscription per socket, a bounded queue of 256 hints or 64 KiB including the in-flight frame, and a ten-second write deadline. These are correctness bounds, not capacity claims.

:::figure{file="figures/fig01_architecture_topology.png" width="15.5"}
Fig. 1. Three-role deployment and trust boundary. The API commits message, sequence and outbox row to PostgreSQL in one transaction and holds no broker client; the worker publishes seven-field hints to ephemeral Redis Pub/Sub; the read-only edge admits one authenticated conversation per socket and revalidates membership before each hint write; readers recover canonical bodies from history.
:::

## 2.3 Transactional Lock Ordering, Revocation, and Admission

The send path is the point where durability, authorization and ordering meet. PostgreSQL's `READ COMMITTED` gives each statement a fresh snapshot, but a single joined statement would evaluate membership in the same snapshot that locked the conversation. If a removal committed while a send waited for the conversation row, `EvalPlanQual` would recheck the locked row, not refresh the joined membership table. The implementation therefore splits the operation: statement one locks the conversation and reads `last_seq`; statement two reads current membership in a new snapshot; later statements resolve idempotent replay, allocate the sequence, and insert the message and outbox row. Listing 1 reproduces the lock and membership statements.

:::listing{title="Listing 1: Two-statement READ COMMITTED lock order preventing stale-membership commits" file="internal/storage/messages.go:36-51"}
```go
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return m, err
	}
	defer tx.Rollback()
	var seq int64
	err = tx.QueryRowContext(ctx, "SELECT last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", app, id).Scan(&seq)
	if err != nil {
		return m, hidden(err)
	}
	// Read membership in a fresh snapshot after the previous lock holder commits.
	var member int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3", app, id, who).Scan(&member)
	if err != nil {
		return m, hidden(err)
	}
```
:::

The same `conversations -> members` order governs leave, removal, role changes, joins and invitation mutations, so a removal and a racing send have one commit order and cannot deadlock against each other [3], [4]. A sender whose membership was removed while it waited observes the removal and commits nothing. A sender that held the lock first commits its message before the removal, and a later send fails. The protocol is pinned to explicit `READ COMMITTED` rather than the server default because a `REPEATABLE READ` transaction would keep its original snapshot and could authorize a removed member. The explicit pin is part of the protocol, not an optimization.

Revocation has a matching read-side rule. History is one lock-free MVCC statement over membership and messages, so a read takes one visibility horizon: it returns pre-revocation messages or `404`, never a message committed after revocation while still claiming membership. Admission is similarly explicit. Invitation expiry is decided after the room lock with `statement_timestamp()`, so a request that waited past its deadline admits nobody. On the socket, admission performs membership check before subscribing, check again before `ready`, and the same predicate immediately before every hint write and on a fifteen-second idle sweep. The check and the write are not atomic; a removal that commits between them can allow one frame, and the next check closes the socket. That residual window is documented rather than hidden.

:::figure{file="figures/fig02_message_lifecycle_sequence.png" width="15.5"}
Fig. 2. Message lifecycle. The API commits message, sequence and outbox row under the conversation lock; the worker claims the row with a lease, publishes Hint v1, and marks it published; the edge revalidates membership, writes the hint, and the reader fetches the contiguous canonical body.
:::

## 2.4 Durable Outbox Handoff, Ephemeral Hints, and Read-Only Edge

The outbox separates commit from publication without weakening either. A claim selects at most one eligible row through a materialized CTE ordered by eligibility and creation time, uses `FOR UPDATE SKIP LOCKED` so concurrent workers do not block each other, mints a fresh lease token, extends the lease, increments the attempt count with saturation, and commits before any network I/O [5]. Publication happens outside the transaction. The mark is fenced by both the event identity and the lease token, so a stale owner cannot mutate a reclaimed or published row. A lost reply after publish leaves the row unmarked; when the lease expires another worker republishes the identical event identity, and the consumer deduplicates.

:::listing{title="Listing 2: Token-fenced SKIP LOCKED outbox lease claim and publication mark" file="internal/storage/outbox.go:49-64, 85-90"}
```sql
WITH candidate AS MATERIALIZED (
 SELECT id, (leased_until IS NOT NULL) AS lease_expired
 FROM outbox
 WHERE app=$1 AND published_at IS NULL AND next_attempt_at <= statement_timestamp()
 ORDER BY next_attempt_at ASC, created_at ASC, id ASC
 LIMIT 1
 FOR UPDATE SKIP LOCKED
)
UPDATE outbox o
SET lease_token = gen_random_uuid(),
    leased_until = statement_timestamp() + ($2 * interval '1 microsecond'),
    next_attempt_at = statement_timestamp() + ($2 * interval '1 microsecond'),
    attempt_count = CASE WHEN o.attempt_count < 9223372036854775807 THEN o.attempt_count + 1 ELSE o.attempt_count END
FROM candidate c
WHERE o.id = c.id AND o.app = $1 AND o.published_at IS NULL AND o.next_attempt_at <= statement_timestamp()
RETURNING o.id, o.event_type, o.app, o.conversation, o.seq, o.created_at, o.attempt_count, o.lease_token, c.lease_expired

UPDATE outbox
SET published_at = statement_timestamp(),
    leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = NULL
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3
```
:::

The two SQL string literals in Listing 2 are reproduced verbatim from the Go source at the cited line ranges; the surrounding Go code opens an explicit `READ COMMITTED` transaction and commits before any broker I/O. Hint v1 has exactly seven fields: schema version, event identity, event type, application, conversation identity, sequence and creation time. It carries no body, sender, message identity or lease token. The channel is application- and conversation-scoped. Redis 8.6.1 runs with `save ""` and `appendonly no`, speaks RESP2, and enforces least-privilege ACLs: the worker may publish only on its application channel pattern, and the edge may subscribe only. The broker is therefore a wake-up bus, not a log [8], [9]. A publish that returns zero subscribers is a successful hint and marks the row, because retrying until a reader appears would pin the backlog forever. The client contract is correspondingly modest: hints are at-least-once, may arrive out of sequence, and must be reconciled through history. The WebSocket framing follows RFC 6455 [6].

On the edge, each socket owns a dedicated non-pooled subscription, a duplicate-suppression ring of 256 event identities, and a bounded outbound queue. Overflow closes the subscription and attempts a dedicated slow-consumer close so the client resynchronizes rather than silently losing the oldest hint. A separate readiness canary checks schema compatibility and a subscribe/unsubscribe round trip on a nil-identity channel, while the API's readiness remains broker-free. The edge can be stopped, redeployed or rolled back without affecting commits or history. The Python reference client provides `WebSocketConnection`, `LiveSubscription` and `RoomSyncer` with no third-party dependency. Table 2 fixes the notation used in the results.

## 2.5 Formal Metrics and Measurement Notation

Let `t_send(i)` be the scheduled send time of write *i* and `t_apply(i,j)` the time at which reader *j* applies the contiguous canonical body. Both are read from one `CLOCK_MONOTONIC` on the generator host. The per-recipient latency is `L(i,j) = t_apply(i,j) − t_send(i)`. For a trial with *N* expected recipient records, the nearest-rank percentile is `P_q = L(⌈qN/100⌉)` for *q* in {50, 95, 99}. A cell statistic is the median of five independent trial-level percentiles; recipients are never pooled across trials. The paired contrast is `Δ_q = C_q − D_q` within one randomized block. Conservation is `B = A/E`, where *A* is the number of bodies independently verified applied through the drain cutoff and *E* the frozen expected cohort; the acceptance requirement is `B = 1` at the trial and aggregate level. Resource notation is equally explicit: `ρ_core` is allocation-normalized CPU utilization as a percentage of a role's effective vCPUs (pinned cores on one host; four for PostgreSQL, two for API/edge/generator, and the strict 1.0 vCPU cgroup cap for Redis on five VMs), `W` is cumulative `sql.DBStats` wait seconds per wall second, and `K` is idle connections closed per second. Server histograms are 13-bucket linear approximations used for diagnosis only; they are never subtracted from client percentiles.

**Table 2**
*Measurement notation and the unit attached to each quantity.*

| Symbol | Definition | Unit |
| --- | --- | --- |
| `t_send(i)` | Scheduled send time of write *i* on the generator clock | monotonic ns |
| `t_apply(i,j)` | Time reader *j* applies the contiguous canonical body | monotonic ns |
| `L(i,j)` | Complete-body latency, `t_apply(i,j) − t_send(i)` | ms |
| `P_q` | Nearest-rank percentile over a trial's expected recipients | ms |
| `C_q`, `D_q` | Cell-level median of five trial percentiles | ms |
| `Δ_q` | Paired contrast `C_q − D_q` within a randomized block | ms |
| `B` | Delivery conservation ratio `A/E` through drain | ratio |
| `ρ_core` | Allocation-normalized CPU (% of effective vCPUs) | % |
| `W` | Cumulative database pool wait per wall second | s/s |
| `K` | Idle database connections closed per second | 1/s |

# 3. Experimental Setup, Verification Harness, and Methodology

## 3.1 Real-Service Invariant Verification Pyramid

The evidence base is layered so that a failure at one level cannot be masked by a pass at another. At the base, a static deployment and security checker inspects rendered Compose configuration, credential placement, ACL text, Redis resource caps, firewall rules and logging policy. Above it, race-enabled Go tests exercise eleven engine packages plus the ingress proxy. The engine compiles with exactly three direct Go dependencies and zero indirect dependencies: `golang-jwt/jwt/v5 v5.3.0`, `gorilla/websocket v1.5.3` and `lib/pq v1.10.9`. The pure-stdlib Python SDK is tested separately, followed by four analysis and telemetry suites that validate percentile arithmetic, conservation reconciliation, rejection paths and SVG provenance. Three Compose smoke checks then prove that an agent can send and a human can read history, that the outbox worker publishes, and that the edge delivers a live hint with history synchronization. At the top, a real-service integration suite runs against PostgreSQL 15.16, Redis 8.6.1 and real WebSocket connections.

Table 3 records the exact scope at commit `8e9e62e`. The integration suite completed 67 tests in 215.222 s, including keepalive, revocation, expiry, backpressure and recovery cases. These checks establish correctness and failure ordering; they are not performance measurements, and the report does not treat a passing invariant test as evidence of capacity.

**Table 3**
*Verification pyramid and observed outcomes at commit `8e9e62e`.*

| Layer | Instrument | Scope | Result |
| --- | --- | --- | --- |
| Static and security | `verify_static.py` | 64 deployment, secret, ACL and cap assertions | 64/64 pass |
| Unit and race | `go test -race ./...` | 11 engine packages plus ingress proxy | all pass |
| Reference client | pure-stdlib `unittest` | connection, subscription, room syncer | 63/63 pass |
| Analysis and telemetry | four `unittest` suites | 16 + 44 + 41 + 77 tests | 178/178 pass |
| Compose smoke | `scripts/smoke.py` | send/history, outbox publish, edge hint | 3/3 pass |
| Real-service integration | `tests/integration.py` | PostgreSQL, Redis, edge, WebSocket | 67/67 in 215.222 s |

## 3.2 Five-VM Cloud Laboratory Topology and Firewall Isolation

The distributed experiment runs on five disposable Freestyle Free guests in one private VPC, `10.66.32.0/24`, with a `2 / 2 / 4 / 2 / 2` vCPU split. The API guest hosts the HTTP API, the worker and the TLS ingress proxy. A second guest hosts one edge. PostgreSQL 15 runs on four vCPUs with `pg_stat_statements` and `track_io_timing` enabled. Redis runs on a two-vCPU host but inside a container strictly capped at `1.0 vCPU` and `2 GiB`, with swap disabled at the same limit. The generator is a bare host that runs all readers, the load generator and the external probe lane on one monotonic clock. Table 4 summarizes the allocation.

**Table 4**
*Five-VM laboratory allocation and network exposure.*

| Guest | vCPU / RAM | Role | Exposure |
| --- | --- | --- | --- |
| `api` | 2 / 4 GiB | API, worker, TLS ingress proxy | Public 443 via managed ingress; private VPC |
| `edge` | 2 / 4 GiB | Read-only WebSocket edge | Private VPC only |
| `postgres` | 4 / 8 GiB | PostgreSQL 15 plus telemetry role | Private 5432 only |
| `redis` | 2 / 4 GiB host | Redis container capped at 1.0 vCPU / 2 GiB | Private 6379 only |
| `generator` | 2 / 4 GiB | Readers, load generator, probes | Public managed route as a client |

The public firewall admits only 80, 443 and 53 on every guest, and the VPC admits exactly five intended TCP paths: API to PostgreSQL, API to Redis, API to edge, edge to PostgreSQL and edge to Redis. Qualification verified that every permitted path accepted all 50 connects, with medians between 0.35 and 0.61 ms (0.351–0.608 ms), and that unpermitted paths timed out rather than refused, which distinguishes a default-deny rule from an idle listener. PostgreSQL's connection log agreed with the matrix: 50 of 51 connections came from the API address and one from a local socket. The generator reached the managed ingress over both address families, and an earlier IPv6 failure was traced to workstation egress rather than provider ingress.

The durable volume was tested separately. A committed 128-byte row with digest `18641e8e8624d51850f0244f5b4438bb` survived a container restart and a full guest reboot that changed `boot_id`, with `fsync=on`, `synchronous_commit=on` and `full_page_writes=on`. This is a persistence check, not a performance result. Every experimental window was torn down to an inventory of zero TLS rules, zero VMs and zero VPCs.

## 3.3 Monotonic Clock Discipline, Least-Privilege Telemetry, and Conservation Accounting

All latency claims use the single Linux generator clock. Server-side timestamps from PostgreSQL, Redis or the edge are diagnostics and are never substituted for the client interval. Cross-host percentiles are treated as independent stage durations, not as an additive decomposition, because subtracting percentiles measured on different clocks is not a valid operation. The client records the scheduled send time before the request, the actual send time, the acknowledgement status and sequence, and the generator lag. Each reader records hint arrival, fetch start and end, applied time, fetch count and the trigger that produced the body. Every scheduled write and every expected recipient is known before the run, so coverage can be audited rather than inferred.

Telemetry is least privilege by construction. The collector reads PostgreSQL through a dedicated read-only telemetry role limited to `pg_read_all_stats` and `pg_stat_statements`, and reads Redis through a read-only `monitor` ACL (`resetchannels -@all +ping +info +pubsub|numsub`), with zero channel authority. No service credential is reused, and the generator carries no telemetry secret. Seven checks are applied to each run: file presence, run-identity integrity, collector health, expected source coverage, the strict broker cap, resource hygiene including container OOM and terminal stop records, and probe completeness. A trial is accepted only if all seven pass; a telemetry failure is not repaired by re-running a passing measurement.

The seven-check policy follows a simple observability rule: a summary is only as trustworthy as its instrumentation [16]. A missing terminal sample, a mismatched run identity or an unverified resource cap invalidates the run even when its latency looks plausible.

Conservation accounting is the methodological core. The frozen schedule defines the expected cohort; the independent reader records define what was applied; the drain cutoff extends the observation window beyond the measure phase so that a late body is counted rather than silently dropped. A trial with any missing, duplicate, identity-mismatched or body-mismatched record is rejected. The same rule applies at the cell and aggregate level: 600,000 expected bodies in the hot cell and 75,000 in the balanced cell must reconcile exactly before a trial can be accepted. Two probe lanes complete the picture. An external lane issues certificate-verified `GET /` requests every two seconds to the managed route, where a declared `404` proves DNS, TCP, TLS and HTTP time-to-first-byte without adding load to a measured API route. An internal lane repeatedly connects from the API guest to PostgreSQL, Redis and the edge, separating service latency from ingress latency.

## 3.4 Reproducible Verification Captures

Figures 3 through 6 preserve the verification record as console captures rather than summaries. Figure 3 shows the static and unit layers: 64 static checks, race-enabled passes across the engine packages and ingress proxy, 63 SDK tests and the four analysis suites totalling 178 tests. Figure 4 shows the disposable-stack gate: three smoke passes followed by 67 real-service integration tests in 215.222 s and a clean teardown with no leaked containers, volumes or networks. Figure 5 shows the five-VM deployment record: identical engine image digest on both engine guests, a migration that exited zero, four readiness responses of 200, zero telemetry preflight errors and a teardown inventory of zero. Figure 6 shows checksum and acceptance records: 352 verified files in the compact baseline manifest and five accepted trials in each cell under the owner-approval requirement.

These captures are included because a number without provenance is not reproducible. Each capture displays the executed workstation command and verbatim observed output at commit `8e9e62e` (with the pinned container image digest `sha256:c8feee66b464…39fed8da` printed in Figure 5); the full captured outputs are preserved in the submission captures directory, and the experimental trial streams remain sealed in the archives inventoried in Section 6. The captures also make failure visible: a skipped check or a missing stop record would appear as an exception or a nonzero exit, not as a silently shorter summary.

:::figure{file="figures/fig03_console_static_and_unit.png" width="15.5"}
Fig. 3. Static and unit verification capture: 64/64 deployment and security checks, race-enabled tests across eleven engine packages plus the ingress proxy, 63/63 SDK tests and 178/178 analysis and telemetry tests.
:::

:::figure{file="figures/fig04_console_integration_verify.png" width="15.5"}
Fig. 4. Disposable-stack verification capture: three Compose smoke passes, 67/67 real PostgreSQL, Redis and WebSocket integration tests in 215.222 s, followed by a clean teardown.
:::

:::figure{file="figures/fig05_console_cloud_cluster_records.png" width="15.5"}
Fig. 5. Five-VM deployment and durability capture: identical engine image on both engine guests, migration exit 0, four readiness responses of 200, zero telemetry preflight errors, post-reboot PostgreSQL row persistence (`18641e8e8624d51850f0244f5b4438bb`), and teardown inventory `{"tls": 0, "vms": 0, "vpcs": 0}`.
:::

:::figure{file="figures/fig06_console_checksums_acceptance.png" width="15.5"}
Fig. 6. Checksum and acceptance capture: 352/352 verified files in the compact baseline manifest, owner approval records for all ten trials, and `accepted: true` (5/5) in each cell under the approval requirement.
:::

# 4. Experimental Results and Bottleneck Analysis

## 4.1 Single-Host Operating Points and Core Saturation

The single-host study fixes the end-to-end endpoint before collecting timings. A cell is accepted only if every scheduled offer in the measured window is issued, every expected recipient body is verified, the per-core CPU mean stays below 80%, no swap or slow fsync appears, and no body or sequence check fails. Each accepted cell contains five independent repetitions, and p99 is powered per repetition with 23,200 to 48,660 measured completions. The study deliberately does not pool recipients across repetitions.

Cell A is the constrained baseline: 20 Go readers plus five Python parity readers, 10 sends per second, one pinned PostgreSQL core. Its median per-trial p50, p95 and p99 are 245.1, 490.5 and 619.3 ms, with 62.9% mean database CPU per core and 118,600 measured bodies; 36,995 parity records agree with the Go readers, and every measure window has zero skips. One warmup-only skipped offer in repetition 501 is retained in the record and excluded from the measure statistic. Cell B is a resource-sensitivity point: the same reader population at 20 sends per second, two PostgreSQL cores and a generator in-flight cap of 16. It yields 186.9 / 383.7 / 474.4 ms, 50.1% mean CPU per core (about 1.00 core in total), 238,840 bodies and 74,765 parity records with zero skips. The preserved one-core pilot at the same 20 sends per second is the counter-example: 386 / 834 / 1,033 ms, 90.6% mean and 103.6% maximum database CPU, 220 measure skips out of 287 total. It is reported as an invalid saturation observation, not as a slow cell.

Cell B is not a single-variable experiment. It changes the offered rate, the number of database cores, service placement and the generator in-flight cap together, so the difference is an operating-point sensitivity, not a causal estimate of one core. The practical conclusion is narrower and still useful: with one core, 10 sends per second is stable and 20 sends per second is not; with two cores, 20 sends per second is stable. The database is the first limit at this scale. Figure 7 shows the median latency distributions with per-repetition ranges and database CPU utilization, and Table 5 summarizes the three operating points.

One instrumentation result deserves explicit correction. A batch-trigger diagnostic reported send-to-hint and hint-to-body sub-intervals, but 70.4% of Cell A completions and 80.7% of Cell B completions arrived through a multi-message history fetch, and the reader stamped the triggering hint onto every message in the batch. The sub-intervals are therefore diagnostics, not a per-message decomposition. The complete-body wait, which is measured directly per recipient, stands.

:::figure{file="figures/fig07_single_host_sensitivity.png" width="15.5"}
Fig. 7. Single-host operating points and core saturation. (a) Complete-body five-repetition median p50/p95/p99 (with per-repetition min–max whiskers) for Cell A (20 readers, 10 sends/s, one PostgreSQL core) and Cell B (20 readers, 20 sends/s, two cores) versus the invalid saturated pilot (20 sends/s, one core, 220 measure skips); (b) mean PostgreSQL per-core CPU against the 80% validity limit (pilot max 103.6%).
:::

**Table 5**
*Single-host operating points; the saturated pilot is preserved as invalid and is not a baseline.*

| Operating point | Readers / rate | PG cores | p50 / p95 / p99 (ms) | DB core mean | Verified bodies | Skips / verdict |
| --- | --- | ---: | --- | ---: | ---: | --- |
| Cell A, constrained | 20 + 5 / 10 sends/s | 1 | 245.1 / 490.5 / 619.3 | 62.9% | 118,600 | 0 measure (1 warmup) / accepted |
| Cell B, sensitivity | 20 + 5 / 20 sends/s | 2 | 186.9 / 383.7 / 474.4 | 50.1% (~1.00 core) | 238,840 | 0 / accepted |
| Saturated pilot | 20 + 5 / 20 sends/s | 1 | 386 / 834 / 1,033 | 90.6% mean, 103.6% max | 220 measure (287 total) | invalid saturation |

## 4.2 Distributed Qualification Ladder and External Ingress Isolation

Before the accepted baseline, a qualification ladder exercised the same five-VM laboratory at four reader populations: 50, 50 at double rate, 100 and 200 readers, each in both the hot-room and balanced-room layout. All eight runs completed with zero skipped offers, zero missing or mismatched bodies and zero slow-consumer closes. The ladder is qualification evidence, not a baseline: its purpose was to prove that admission, telemetry and teardown behave at the intended scale. The 200-reader rung already reproduced the eventual operating profile, with 230.7 / 392.6 / 471.8 ms in the hot room and 202.5 / 332.3 / 357.3 ms in the balanced rooms.

The same qualification window also exposed an external condition that a server-only measurement would have misattributed. At 08:00 UTC during an observer-overhead run, the external probe captured a public TLS ingress burst on a static `GET /` that returns a declared `404`: HTTP maximum rose to 547.5 ms, p95 to 330.0 ms and TLS maximum to 372.3 ms, while the server-side API history p99 (97.2 versus 95.8 ms) and edge revalidation p99 (94.5 versus 95.0 ms) stayed flat. The burst was in the managed ingress path, not in the messaging service. A clean-ingress telemetry-on run then measured 203.8 / 387.6 ms at p50 / p99, matching or beating the telemetry-off run at 207.8 / 431.5 ms. The probe lane is therefore not decoration: without it, a provider-side jitter event could have been reported as collector overhead or as an engine regression. Figure 8 combines the ladder and the ingress comparison.

:::figure{file="figures/fig08_capacity_ladder_and_ingress.png" width="15.5"}
Fig. 8. Qualification capacity ladder and ingress isolation. (a) Complete-body p50 and p99 at 50×5, 50×10, 100×5 and 200×5 in both room layouts (zero skips across all eight runs); (b) external `GET /` → `404` ingress burst at 08:00 UTC compared with flat server-side API history and edge revalidation p99, plus the clean-ingress telemetry-on versus telemetry-off comparison note.
:::

## 4.3 Five-VM Paired Baseline: Hot Room versus Balanced Rooms

The accepted baseline holds the infrastructure, offered rate, reader count, body size and phase durations fixed while changing recipient fanout and conversation-lock placement together. Two hundred readers share an offered rate of five sends per second during a 30 s warmup, a 120 s measure phase and a 10 s drain, with 128-byte bodies and a 100-message history page. Cell C routes all readers into one hot room; Cell D distributes the same readers across eight balanced rooms. Five randomized paired blocks use seeds 3001 through 3005, and every trial performs a full database and broker reset before preparation. Stock Go `database/sql` pools are frozen at `api 16/4`, `edge 12/4` and `worker 4/2` (maximum open / maximum idle), with five-minute idle and thirty-minute lifetime. The broker cap is enforced at `1.0 vCPU / 2 GiB`.

All ten accepted trials completed their measured cohorts: 600,000 bodies in Cell C and 75,000 in Cell D, for 675,000 of 675,000 verified applied bodies. Every trial recorded zero skipped offers, zero missing bodies, zero identity mismatches, zero body mismatches, zero slow-consumer closes, telemetry 7/7 and an owner approval record bound to its exact qualification and criteria digests. Cell C's median per-trial p50 / p95 / p99 is 230.665 / 387.992 / 507.858 ms, with interquartile ranges of 15.377 / 21.816 / 70.139 ms and ranges of 225.303–270.871 / 374.446–465.328 / 448.823–583.659 ms. Cell D's median is 196.713 / 329.586 / 360.577 ms, with much tighter interquartile ranges of 5.807 / 1.545 / 5.397 ms. All five paired blocks have `C > D` at every percentile. The median paired contrast is +34.248 / +58.406 / +103.384 ms. Table 6 reports the cell statistics and the sensitivity checks, Table 7 records the trial-level evidence, and Figure 9 shows the per-trial distributions.

The ordering is not an artifact of the interruptions. Two blocks are cross-window because workstation-side preparation errors forced a retry in a later window. Restricting to the three strictly same-window blocks (1, 3 and 4, `n = 3`) yields the identical median contrast of +34.248 / +58.406 / +103.384 ms. Substituting the preserved Window 1 hot-room attempt (237.5 / 405.9 / 519.7 ms) for the Window 3 attempt (270.9 / 465.3 / 583.7 ms) leaves both the Cell C medians and the paired medians unchanged. The hot room is consistently slower, but the experiment changes fanout and lock placement together, so the result is an operating profile rather than a single-variable causal estimate of either factor.

:::figure{file="figures/fig09_distributed_paired_cd.png" width="15.5"}
Fig. 9. Five-VM paired baseline. Per-trial p50/p95/p99 for Cell C (one hot room) and Cell D (eight balanced rooms) across five randomized blocks, with the paired contrast positive in 5/5 blocks at every percentile.
:::

**Table 6**
*Cell summaries, paired contrasts and sensitivity checks. Cell statistics summarize five independent trial percentiles; recipients are never pooled. Deltas are Cell C minus Cell D.*

| Series | n | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Cell C median | 5 | 230.665 | 387.992 | 507.858 |
| Cell C IQR | 5 | 15.377 | 21.816 | 70.139 |
| Cell C range | 5 | 225.303–270.871 | 374.446–465.328 | 448.823–583.659 |
| Cell D median | 5 | 196.713 | 329.586 | 360.577 |
| Cell D IQR | 5 | 5.807 | 1.545 | 5.397 |
| Cell D range | 5 | 189.833–197.270 | 324.972–330.685 | 353.816–404.857 |
| Paired contrast, median (5/5 `C > D`) | 5 | +34.248 | +58.406 | +103.384 |
| Paired contrast, range | 5 | +30.929–+81.038 | +49.474–+134.688 | +83.803–+224.036 |
| Same-window blocks 1/3/4, median | 3 | +34.248 | +58.406 | +103.384 |
| Substituted preserved attempt, C median / contrast median | 5 | 230.665 / +34.248 | 387.992 / +58.406 | 507.858 / +103.384 |

The end-to-end delivery conservation check is reported separately because it is the strongest evidence that latency was not purchased by dropping bodies. Eight of ten trials match every conservation count to the exact integer: all five Cell D trials at 18,750 / 18,750 and three Cell C trials at 150,000 / 150,000. The remaining two Cell C trials, `C-r0` and `C-r3`, show a clean-shutdown tail of 0.061% and 0.080%, at most 0.08%. Raw reader records confirm that all 200 of 200 readers applied `seq = 750` through recovery, triggered by the sender-done or piggyback history fetch, and closed their sockets cleanly before the worker published the final sequence. Their publish-subscriber sums are 149,999 and 149,975, with 149,908 and 149,880 hint frames written. This is a reader-exit-after-recovery race, not a lost or mismatched body: 100% of measure bodies and 100% of total trial bodies were independently verified applied. Figure 10 presents the conservation ledger.

All three interrupted attempts are preserved. Two preparation attempts failed with a workstation `URLError` before any load was launched. One hot-room attempt completed with 120,000 / 120,000 bodies but its controller failed to stop the PostgreSQL observer, leaving the telemetry file without a terminal stop record; it was retained as a client-valid attempt with telemetry 5/7 and used only in the substitution sensitivity check. No passing trial was re-run to hide a failure, and no failing attempt was deleted. The three windows consumed 4,082 s, 13.607 vCPU-hours and 27.213 GiB-hours in total, and each was torn down to zero TLS rules, zero VMs and zero VPCs.

:::figure{file="figures/fig10_delivery_conservation.png" width="15.5"}
Fig. 10. Delivery conservation ledger. Eight of ten trials match the expected cohort exactly (5/5 Cell D at 18,750; 3/5 Cell C at 150,000); `C-r0` and `C-r3` retain a 0.061% and 0.080% clean-shutdown reader-exit-after-recovery tail while all 200/200 readers applied the final sequence and 100% of bodies were verified.
:::

**Table 7**
*Trial-level distributed record. CPU values are percentages of each role's effective vCPU allocation (4 PostgreSQL, 2 API, 2 edge, 1.0 Redis cap); pool wait is cumulative wait seconds per wall second; handler means are 13-bucket server histograms used diagnostically.*

| Trial (win, seed) | Bodies | p50 / p95 / p99 (ms) | PG / API / Edge / Redis CPU (%) | Pool wait API / Edge (s/s) | API hist / Edge reval (ms) | Telemetry / conservation |
| --- | ---: | --- | --- | --- | --- | --- |
| C-r0 (`win1`, 3001) | 120,000 | 228.2/379.1/448.8 | 50.2/20.4/19.8/5.2 | 21.61/39.10 | 39.0/43.2 | 7/7; 0.061% tail |
| C-r1 (`win1`, 3002) | 120,000 | 225.3/374.4/534.1 | 46.0/19.2/19.6/5.3 | 20.62/37.49 | 37.2/41.4 | 7/7; exact 150,000 |
| C-r2 (`win3`, 3003) | 120,000 | 270.9/465.3/583.7 | 54.9/24.7/19.2/6.1 | 32.88/39.80 | 59.7/44.2 | 7/7; exact 150,000 |
| C-r3 (`win1`, 3004) | 120,000 | 243.6/388.0/464.0 | 52.4/21.6/19.0/5.2 | 27.09/38.16 | 48.3/42.3 | 7/7; 0.080% tail |
| C-r4 (`win1`, 3005) | 120,000 | 230.7/400.9/507.9 | 51.2/21.4/19.5/5.0 | 25.18/39.93 | 46.2/44.4 | 7/7; exact 150,000 |
| D-r0 (`win2`, 3001) | 15,000 | 197.3/329.1/365.0 | 26.0/8.4/5.8/2.8 | 0.30/0.49 | 18.5/14.0 | 7/7; exact 18,750 |
| D-r1 (`win1`, 3002) | 15,000 | 191.1/325.0/353.8 | 25.6/7.7/7.1/2.2 | 0.29/0.75 | 16.6/16.5 | 7/7; exact 18,750 |
| D-r2 (`win1`, 3003) | 15,000 | 189.8/330.6/359.6 | 26.2/8.1/6.6/2.4 | 0.33/0.69 | 18.1/15.3 | 7/7; exact 18,750 |
| D-r3 (`win1`, 3004) | 15,000 | 196.9/329.6/360.6 | 27.5/7.7/6.0/2.2 | 0.33/0.64 | 18.5/15.4 | 7/7; exact 18,750 |
| D-r4 (`win1`, 3005) | 15,000 | 196.7/330.7/404.9 | 26.8/7.1/6.4/2.2 | 0.29/0.66 | 17.3/15.9 | 7/7; exact 18,750 |

## 4.4 Primary Discovery: Bottleneck Migration via Client Pool Churn

The intuitive expectation is that a hot room with 200 per-socket subscriptions and 150,000 broker frames saturates Redis or the edge. The measurements reject that explanation. Redis, capped at one vCPU and 2 GiB, uses 5.0%–6.1% of its cap in Cell C and 2.2%–2.8% in Cell D, with a peak heap of 1.42–1.44 MiB across both cells (1.42 MiB in Cell C; 1.42–1.44 MiB in Cell D) and resident memory of 12.88–13.00 MiB. Outbound traffic is 320.0–321.1 KiB/s in Cell C and 45.7–45.8 KiB/s in Cell D, a ratio close to the eightfold fanout difference. Worker publish averages 0.75–1.16 ms, and edge hint writing averages 0.051–0.054 ms with a p99 of 0.496 ms. The broker path is cheap in absolute terms.

The database engine is not saturated either. Across the roughly 117 s interior window in Cell C, the top statements recorded by `pg_stat_statements` execute for only 17.6–22.1 s, or 3.8%–4.7% of four vCPUs, with a cache hit ratio of 0.999976–0.999978 and zero deadlocks. Per-hint membership revalidation averages 0.036–0.054 ms across about 117,000 calls, and API history averages 0.111–0.150 ms across about 82,000–85,000 calls. Yet the API history handler averages 37.2–59.7 ms and edge revalidation 41.4–44.4 ms, roughly 300× to 1,150× the raw SQL time (312×–397× for API history; 798×–1,146× for edge revalidation). That gap cannot be explained by SQL execution.

The mechanism is connection churn in the stock Go pool. `MaxIdleConns=4` is far below `MaxOpenConns` (16 for the API, 12 for the edge), so both pools discard connections between bursts and re-dial them on the next request. The result is 62–76 idle closes per second across the two pools: 44.4–46.5 API plus 29.2–29.7 edge in Cell C, and 31.7–35.2 API plus 29.9–30.3 edge in Cell D. Each close and re-dial forces PostgreSQL to fork or tear down a backend, which raises kernel `system` CPU above `user` CPU: 25.3%–28.4% versus 18.1%–19.6% in Cell C, and 16.8%–17.9% versus 9.2%–9.9% in Cell D. The same churn accumulates 20.6–32.9 s/s of API pool wait and 37.5–39.9 s/s of edge pool wait in the hot cell, about 58–73 s/s combined. Handler time is dominated by waiting for a connection and by the kernel work of replacing it, not by the query. This is bottleneck migration: the broker and the SQL engine are not the limit, but the client-side idle-connection policy turns every handler acquisition into backend churn.

The mechanism is inferred, not manipulated. The pools were frozen deliberately as the baseline configuration, and no trial changed `MaxIdleConns`. The evidence is convergent rather than causal: idle-close counters, pool wait counters, PostgreSQL kernel CPU split, and handler means all move in the same direction and are consistent with the proposed chain. The follow-up experiment in Section 5.3 turns the inference into a test. Figure 11 shows the migration, and Table 8 collects the evidence.

:::figure{file="figures/fig11_bottleneck_migration.png" width="15.5"}
Fig. 11. Bottleneck migration. Broker CPU, heap and publish latency remain far below their caps; SQL execution remains at most 4.8% of four vCPUs (3.8%–4.7% rounded); stock `MaxIdleConns=4` churn drives 62–76 idle closes/s, PostgreSQL system CPU above user CPU, and 58–73 s/s of combined pool wait in the hot cell.
:::

**Table 8**
*Mechanism evidence across the ten accepted trials. Ranges cover the five trials of each cell.*

| Observation | Instrument | Cell C | Cell D | Reading |
| --- | --- | --- | --- | --- |
| Redis CPU against 1.0 vCPU cap | cgroup | 5.0–6.1% | 2.2–2.8% | large headroom |
| Redis peak heap / RSS | `INFO` | 1.42 / 12.88–13.00 MiB | 1.42–1.44 / 12.92–12.95 MiB | payload-independent |
| Redis outbound | `INFO` | 320.0–321.1 KiB/s | 45.7–45.8 KiB/s | tracks fanout |
| Worker publish mean | histogram | 0.75–1.16 ms | 0.59–0.91 ms | broker call cheap |
| Edge hint write mean | histogram | 0.051–0.054 ms | 0.056–0.075 ms | framing cheap |
| SQL execution, top statements | `pg_stat_statements` | 17.6–22.1 s / ~117 s | 5.35–5.90 s total | C: 3.8–4.7% of 4 vCPU |
| Cache hit / deadlocks | `pg_stat_database` | 0.999976–0.999978 / 0 | 0.999960–0.999965 / 0 | memory not limiting |
| Revalidation / history SQL mean | `pg_stat_statements` | 0.036–0.054 / 0.111–0.150 ms | 0.039–0.073 / 0.141–0.164 ms | sub-millisecond |
| API / edge pool wait | `sql.DBStats` | 20.6–32.9 / 37.5–39.9 s/s | 0.29–0.33 / 0.49–0.75 s/s | queueing in hot cell |
| Idle closes, API + edge | `sql.DBStats` | 73.6–76.2 /s | 61.7–65.3 /s | 62–76 /s overall (`MaxIdleConns=4`) |
| PostgreSQL system vs user CPU | `/proc/stat` | 25.3–28.4% vs 18.1–19.6% | 16.8–17.9% vs 9.2–9.9% | kernel cost dominates |
| API history / edge revalidation mean | histograms | 37.2–59.7 / 41.4–44.4 ms | 16.6–18.5 / 14.0–16.5 ms | C: ~300×–1,150× SQL time |

# 5. Discussion, Limitations, and Telemetry-Driven Future Work

## 5.1 Architectural Implications

The first implication is that durable authority and live delivery can be separated cleanly, provided the broker is never promoted to a source of truth. Commits and history survive a broker outage because the API has no broker client. Hints survive a worker crash because the lease is a database row and republication reuses the event identity. Readers survive lost hints because the cursor and canonical history define recovery. The price is at-least-once, possibly out-of-order notification and a client-side reconciliation contract. That price is visible in the interface rather than hidden in the broker.

The second implication is that client connection policy is part of the system architecture. The baseline deliberately froze `MaxIdleConns=4`, a common default, and that default became the dominant cost once the service was distributed. A database with spare CPU and a broker with spare CPU can still produce hundreds of milliseconds of handler latency when every request re-establishes a backend. Capacity planning that watches only server CPU would miss this entirely. The practical remedy is ordinary: set idle capacity consistent with open capacity and re-measure. The architectural lesson is that pool state belongs in the observability model alongside query time.

The third implication concerns measurement. A hint benchmark would have reported a fast broker and missed the reader's wait. An API-only benchmark would have hidden the edge. A server-side percentile would have hidden the connection churn. The complete-body endpoint, measured per recipient on one clock, is the only quantity that reflects what a user experiences, and it is also the quantity that made the bottleneck visible. The external probe lane completes the argument: some latency belongs to infrastructure outside the service, and a disciplined baseline must be able to say so without guessing.

## 5.2 Threats to Validity and Explicit Scope Boundaries

The baseline is descriptive. It covers one offered rate, five paired repetitions and one hardware allocation. It does not estimate a rate curve, a confidence interval for a population of clusters, or a production capacity envelope. The five guests are multi-tenant Free virtual machines without provider-wide isolation guarantees, so absolute latency includes provider variance that a dedicated cluster would not show. The paired design and the two sensitivity checks reduce the risk that a window-specific event drives the ordering, but they do not eliminate it.

Cell C versus Cell D changes fanout and conversation-lock placement together. The observed difference is therefore an operating profile, not a single-variable causal effect. The pool-churn mechanism is inferred from counters rather than manipulated, so it is a well-supported hypothesis with a named falsifier, not an established causal estimate. Redis is ephemeral, with no persistence, failover or cluster test; the durability claim belongs to PostgreSQL. TLS terminates at the managed ingress, not inside the edge, and all identities and bodies are synthetic. Server histograms are bucket approximations used only for diagnosis. Table 9 states each threat and the control or residual bound.

**Table 9**
*Threats to validity and the corresponding control or explicit bound.*

| Threat | Claim affected | Control or residual bound |
| --- | --- | --- |
| Multi-tenant Free VMs | Absolute latency | Five paired blocks plus two sensitivity checks; no provider-wide isolation claim |
| Joint fanout and lock placement | Causal attribution to fanout | Reported as an operating profile; pool experiment isolates the client policy |
| Stock pools not manipulated | Pool-churn mechanism | Convergent counters; falsifiable intervention in Section 5.3 |
| Two cross-window pairs | Paired ordering | Same-window `n = 3` and substitution check preserve the median contrast |
| One rate, five repetitions | Generality | Descriptive medians and ranges; no rate curve or population interval |
| Ephemeral broker, no failover | Broker durability | Hints are at-least-once; history is canonical; no Redis durability claim |
| One generator clock | Cross-host timing | Client percentiles only; server histograms never subtracted or pooled |
| Synthetic identity, TLS at ingress | Production security | Scope stated explicitly; no mobile, issuer or load-balancer claim |

## 5.3 Falsifiable Future Experiments

Three experiments follow directly from the results. The first isolates pool churn. If `MaxIdleConns` is raised to `MaxOpenConns` for the API and edge while everything else is held fixed, the idle-close rate, PostgreSQL system CPU, pool wait and complete-body p99 should all fall together. If p99 stays flat while churn falls, the pool explanation is wrong and the remaining delay must be sought elsewhere. The second tests room-level subscription coalescing. One subscription per active room per edge replica would reduce 200 subscriptions to 1 and 150,000 broker frames to 750 while preserving the 150,000 per-recipient membership revalidations and the same history reads. Because Redis is already below 6.1% of its cap, the prediction is bottleneck migration rather than a large latency win: broker cost falls, but p99 moves little unless the pool path also changes. A null result would be informative, because it would locate the binding constraint in the PostgreSQL client path. The third experiment is a multi-replica fault-injection study. Two or three edge replicas behind a load balancer, with broker, edge and issuer failures injected during the measure phase, would test whether delivery conservation and recovery hold when the failing component is replicated rather than singular. Table 10 summarizes the hypotheses, interventions and falsifiers.

**Table 10**
*Falsifiable follow-up experiments derived from the observed bottleneck.*

| Hypothesis | Intervention | Primary metric | Falsifier or predicted outcome |
| --- | --- | --- | --- |
| H1: pool churn binds handler latency | Set `MaxIdleConns = MaxOpenConns` (API 16, edge 12), rerun both cells with the same seeds | p99, idle closes/s, PG system CPU, pool wait | If p99 is unchanged while churn falls, pool queueing is not binding |
| H2: room-level coalescing migrates the bottleneck | One subscription per room per edge replica (`200 → 1`); `150,000 → 750` frames | p99, Redis CPU and egress | Broker cost falls but p99 stays near baseline; a large p99 win would falsify the pool explanation |
| H3: replication preserves conservation under faults | Two to three edge replicas plus broker, edge and issuer kills during measure | Bodies applied, recovery time, close codes | Any lost body, duplicate canonical row or unrecovered reader falsifies the contract |

# 6. Conclusion

This report separated durable authority from live delivery and evaluated the separation under controlled and distributed conditions. The engine commits message, sequence and outbox row atomically, hands the event to an ephemeral broker through a token-fenced lease, and lets a read-only edge wake authorized readers without ever becoming a second write path or a second source of truth. The invariant layer is verified against real services: 64 static checks, race-enabled tests over eleven engine packages and the ingress proxy, 63 SDK tests, 178 analysis and telemetry tests, three smoke passes and 67 integration tests in 215.222 s.

The empirical result is a sequence of operating points rather than a single number. On one host, 20 readers at 10 sends/s complete every body at a median of 245.1 / 490.5 / 619.3 ms; at 20 sends/s the one-core configuration saturates and is preserved as invalid, while two cores restore stability at 186.9 / 383.7 / 474.4 ms with 238,840 bodies. On five VMs, 675,000 of 675,000 bodies are verified applied with zero skips, mismatches or slow-consumer closes. The hot room is slower than the balanced rooms by +34.2 / +58.4 / +103.4 ms at the paired median, positive in all five blocks and invariant under both sensitivity checks, with a clean-shutdown tail of at most 0.08% that is explained by reader exit after recovery rather than body loss.

The explanatory result is bottleneck migration. Redis never exceeds 6.1% of its one-vCPU cap, broker publish and hint-write costs are sub-millisecond to low-millisecond, and SQL execution stays at most 4.8% of four vCPUs (3.8%–4.7% rounded). The dominant cost is the stock Go client pool: `MaxIdleConns=4` forces 62–76 idle closes per second, drives PostgreSQL system CPU above user CPU, and inflates handler time 300×–1,150× above SQL execution in the hot cell. Connection-pool policy, not the broker, is the binding constraint at this scale. The finding is bounded to one rate, five repetitions and one allocation, and the report names the experiment that would overturn it.

All source code, verification suites, and archived experiment records are publicly available at https://github.com/chandra-deb/campusly-messaging-engine, and Table 11 inventories the reproducibility artifacts. Verification ran at `8e9e62eafb130eff86e400d251974df3fdae175d`, the distributed baseline at `bfd1ea3239fc6622857190c890fd0010e1f39550`, and the compact baseline record was committed at `b483dea852fa6b1dab397e9ea34701417b3cf745`. The four append-only PostgreSQL migrations carry registry checksums `88c049327923268c77ced5d5461c2a389e42ac01a7fa4e5283060e159b8be539`, `ebb822889891befe22476d0efd9f38955a0bb5d3e8e3df3fd19647cf5b263ccb`, `83b1c4c1c83deae2614bdc33793f616234370b91d37a62eeab7c7468c34aaac9` and `bad92cbf32aafd8cd576d97f3268460e3be6195563fa88c105a09cbdedd5ed9d`; the registry pins `MinSupportedVersion = MaxSupportedVersion = 4`.

**Table 11**
*Reproducibility artifact and checksum inventory. Commits are abbreviated to seven characters; archive digests are SHA-256.*

| Artifact family | Revision / evidence | Checksum or verification |
| --- | --- | --- |
| Foundational durable store | impl `64f0a99`; evidence `7777cb1` | invariant and integration evidence captured |
| Group lifecycle and revocation | impl `d7db8fc`; merge `e15e45b` | race-enabled package suite and barrier tests |
| Invitations and discovery | impl `cbdfa9f`; merge `e407365` | migration 003 checksum `83b1c4c1…` |
| Transactional outbox worker | impl `3658167`; merge `2c9b08e` | migration 004 checksum `bad92cbf…` |
| Read-only WebSocket edge | impl `b506005`; hardening `23619e1`; merge `0c43aec` | 67/67 integration tests at merge |
| Single-host sensitivity archive | measurement `d5196c5` / `a6cae93`; gate `ba58673`; merge `c08ac4c` | `89a8e044cb7995fbf7af58c7f49c52508881596d6ace00569a69ab11b6dc20d6`, 36,219,296 B |
| Five-VM distributed baseline | execution `bfd1ea3`; evidence `b483dea`; merge `8e9e62e` | `62ada890ac7b652d5daa90a7abbe2a6c6f6756b91b6ffc061093ad27a9776810`, 56,004,407 B; 352-file manifest |
| End-to-end gate at merge | `8e9e62e` | 64/64 static; 178/178 analysis; 3/3 smoke; 67/67 in 215.222 s |

# Reference

[1] J. Dean and L. A. Barroso, “The Tail at Scale,” *Communications of the ACM*, vol. 56, no. 2, pp. 74–80, 2013.

[2] M. Kleppmann, *Designing Data-Intensive Applications*. Sebastopol, CA: O’Reilly Media, 2017.

[3] PostgreSQL Global Development Group, “Transaction Isolation,” in *PostgreSQL 15 Documentation*, §13.2, 2024. [Online]. Available: https://www.postgresql.org/docs/15/transaction-iso.html

[4] PostgreSQL Global Development Group, “Explicit Locking,” in *PostgreSQL 15 Documentation*, §13.3, 2024. [Online]. Available: https://www.postgresql.org/docs/15/explicit-locking.html

[5] PostgreSQL Global Development Group, “SELECT,” in *PostgreSQL 15 Documentation*, Part VI (SQL Commands), 2024. [Online]. Available: https://www.postgresql.org/docs/15/sql-select.html

[6] I. Fette and A. Melnikov, “The WebSocket Protocol,” RFC 6455, IETF, 2011.

[7] Y. Sheffer, D. Hardt, and M. Jones, “JSON Web Token Best Current Practices,” RFC 8725, IETF, 2020.

[8] Redis Ltd., “Redis Pub/Sub,” *Redis Documentation*, 2026. [Online]. Available: https://redis.io/docs/latest/develop/pubsub/

[9] Redis Ltd., “ACL,” *Redis Documentation*, 2026. [Online]. Available: https://redis.io/docs/latest/operate/oss_and_stack/management/security/acl/

[10] C. Richardson, *Microservices Patterns: With Examples in Java*. Shelter Island, NY: Manning Publications, 2018.

[11] P. Helland, “Life Beyond Distributed Transactions: An Apostate’s Opinion,” *ACM Queue*, vol. 14, no. 5, pp. 69–98, 2016.

[12] J. Kreps, N. Narkhede, and J. Rao, “Kafka: a Distributed Messaging System for Log Processing,” in *Proceedings of the NetDB Workshop*, 2011, pp. 1–7.

[13] S. Newman, *Building Microservices*, 2nd ed. Sebastopol, CA: O’Reilly Media, 2021.

[14] L. A. Barroso, U. Hölzle, and P. Ranganathan, *The Datacenter as a Computer: Designing Warehouse-Scale Machines*, 3rd ed. San Rafael, CA: Morgan & Claypool, 2018.

[15] A. Wiggins, “The Twelve-Factor App,” 2011. [Online]. Available: https://12factor.net

[16] B. Beyer, C. Jones, J. Petoff, and N. R. Murphy, Eds., *Site Reliability Engineering: How Google Runs Production Systems*. Sebastopol, CA: O’Reilly Media, 2016.
