# Roadmap and task briefs

F0 is the authorized bootstrap. Subsequent milestones are proposals until selected by the owner; the active target is full completion of the standalone engine, SDK, study and report through F6 (F7 and F8 remain separately authorized). Follow [AGENTS.md](../../AGENTS.md) for branch/worktree isolation, pre-design architecture consultancy, multi-model orchestration and cross-family review. Each milestone exit requires clean verification (`make check` and `make verify`), a scoped commit, SHA-pinned evidence with exact positive/negative test commands, changed contracts/diagrams, a living report revision, a story-driven teaching chapter under `docs/learning/` (plus blog updates where specified), remaining risks, the next task ID and an immutable annotated local tag (`<milestone>-verified`) on the verified baseline plus evidence and handoff commit. Record owner acceptance separately. All experiments require a frozen protocol. Keep historical Core read-only.

| ID and dependency | Deliverable and boundary | Acceptance and evidence | Report and writing |
| --- | --- | --- | --- |
| F0 • founding brief | Local Go, verification keys, DM/group provisioning, membership, ordered send/history and pending outbox. Core adapter and live delivery deferred. | Reproduce fresh DB, denials, concurrent replay, rollback, restart and cross-app isolation. See F0 handoff. | Architecture, consistency, first functional observations, gateway and retry blog drafts. |
| F1 • F0 reviewed | Close group lifecycle. F1.1 handles revocation and roles. F1.2 adds invitations, public discovery and idempotent group provisioning. No public history or Core role checks. | Concurrent remove/send/history, last-manager policy, closed DMs, cross-app denials, historical-data migration; repeat provision with conflict detection. | Revocation ordering, admission criteria, privacy trade-offs; blog on the last authorized write. |
| F2 • F1 membership boundaries verified | Worker, Redis hints, authenticated WebSockets and history catch-up. Start with one broker subscription per authorized socket. | Two identities and a revoked member, duplicate publish, expiry, client stall, restart, full-body sync and shutdown. Record distinct commit/publish/hint/body events. No optimization study. | Event distribution, live-auth diagram, blog on gaps after reconnect. |
| F3 • F2 parity checks pass | Go load generator, instrumentation and Python analysis; a small approved A2 baseline. Preserve every pilot. | Check expected fanout against canonical history, validate percentiles on a hand-computable fixture, demonstrate generator headroom. Freeze manifest before collecting raw trials; regenerate a figure and table independently. | Method, baseline and uncertainty, blog on notification vs body latency. |
| F3.2 • F3.1 accepted | Qualify a disposable distributed lab and freeze a reproducible A2 baseline. Keep one API, worker, edge, PostgreSQL and Redis. **Owner-accepted (7 December 2026):** five-guest Freestyle Free lab, owner-approved frozen `200 readers × 5 sends/s` manifest, and 10 accepted trials in 5 paired C/D blocks (`cells/cell-{C,D}` `accepted: true`, `5/5` each under `--require-approved`). | Compare hot-room and balanced-room feasibility. Complete: `600,000/600,000` Cell C and `75,000/75,000` Cell D measure bodies, `5/5` paired `C > D` at every percentile, all 3 interrupted attempts preserved, both sensitivity checks invariant, clean-tree `make check`/`make verify` and independent cross-family audits `PASS` at `1ddebb6`, locally merged to `main` and tagged `f3.2-verified` (no push). F6 proceeds next in a dedicated session; F4/F5 deferred. | Distributed timing, qualification, room fanout, stock Go pool churn, and an executable F4 bottleneck-migration prediction. |
| F4 • F3.2 accepted and separately authorized | Room-level subscription aggregation behind a same-binary switch. Preserve per-hint and history authorization, queues, and durable writes. | Rerun A2 and A3 within both frozen cells under matched allocations and trial seeds. Verify concurrent join, final unsubscribe, revocation, bounded fanout and recovery. Preserve regressions. | Broker frames, edge cost, database contention, complete-body latency, and paired trial deltas. |
| F5 • deferred until after F6 | Fixed replica/fault experiments with one shared messaging DB and broker. | Compare one, two and four replicas under equal budgets and under additional resources. Measure recovery and correctness across the deferred fault matrix below. | Failure isolation and horizontal scale. |
| F6 • available audited evidence | Freeze defensible claims, references, reproduction appendix and course-template derivative. No new features. | Verify each figure against raw inputs and rendered captions. Check course notice, body-page rule and print/PDF. Owner reviews, studies and submits separately. | Final discussion, negative results, limitations; prepare supervisor walkthrough. |
| F7 • explicit integration approval | Core signed-token adapter and TypeScript client, with safe retry on provisioning. No automatic migration of historical conversations. | In separate authorized changes, confirm subject mapping, H5 renewal/cursor isolation and communication through issuer downtime. | Integration constraints, compatibility guide and SDK learning example. |
| F8 • F7 and approved durable-event policy | Acknowledged event consumption and agent client. Keep the AI runtime in its own project. | Crash before/after ack, deduplication, retention expiry, removal on replay, distinct machine attribution and service delegation denial. | Event-consumer guarantees; blog on the difference between hint and task. |

## F1.1 — next executable brief

Read AGENTS.md and F0 handoff first. Design the migration from existing role=member rows. Define who can bootstrap a manager and who can remove whom. Start with app-scoped provisioner management; document the last-manager rule before adding member-admin powers. Add group-only leave and authorized removal, with current membership checked under the same serialization order as send. Decide and document the visibility boundary of a read already in flight. Preserve fixed DMs. Keep join semantics and history cursor behavior explicit, including possible immediate rejoin of an open group. Do not imply a ban. Test a real DB race with an ordering barrier, same-subject/different-kind and cross-app denials, removal followed by retry, and migration of existing F0 rows. Update OpenAPI, SDK, report, membership ADR and evidence. Stop after F1.1.

## F2.1 — reliable handoff from commit to live transport

After authorization and verified F1 boundaries, pick one unpublished event, publish a metadata-only scoped hint, then mark success. Specify lock/lease behavior and order under retries before implementing the worker. Bound retry and expose backlog/age. First test broker offline during a commit, crash after publish, repeated event IDs and zero subscribers. F2.2 adds socket readiness, bounded queues, closure on expiry, reauthorization and history recovery. An artificial consumer is sufficient. No LLM or benchmark in F2.

## F3.1 — report-critical instrumentation

Before collecting timings, produce a parity table for the exact operations being compared. Identify any extra fetches. Use a single monotonic client clock and save a record per scheduled write and expected recipient. Check a synthetic fixture where a hint precedes the HTTP ACK and another where a fetch is missing. Then pilot one cell. Log generator lag, DB waits and client CPU. Revise sample sizes before freezing if p99 would be meaningless. The manifest must pin revision, resources, seeds and analysis. Stop if fewer than the required checks pass. Preserve incomplete evidence.

## Research sequence

F3.2 has measured the distributed A2 candidate baseline, pending explicit
owner acceptance. After separate authorization, F4 reruns matched A2 and
A3 under the frozen infrastructure, instrumentation and workload. F6
synthesizes available audited evidence. F5 and the research extensions
below follow the current report cycle as separately scoped studies.

## Deferred research

### Authorization consistency and cost

Study the cost of per-hint membership validation and compare against
independently scheduled periodic revalidation, event-driven invalidation,
and a hybrid that reconciles events periodically. Explore batched checks,
revocation-aware caching and history-fetch coalescing separately.

| Variant | Redis subscription | Edge authorization |
| --- | --- | --- |
| A2 | Per socket | Per hint |
| A3 | Per active room per replica | Per hint |
| A2-P | Per socket | Periodic |
| A3-P | Per active room per replica | Periodic |

Measure complete-body performance, revocation latency, and stale-notification
exposure. Schedule periodic checks independently during continuous traffic.
An event-driven design must account for missing or delayed invalidations,
process failure, and leave/rejoin races. Retain transactional write
authorization and authorized history reads unless a separately authorized
study deliberately changes those guarantees.

### Database connection-pool churn

The F3.2 candidate baseline found that stock Go `database/sql` settings
(`MaxIdleConns=4` against `MaxOpenConns=16` on the API and `12` on the
edge) force roughly `62–76` idle connection closes and PostgreSQL backend
re-forks per second, with `20.6–39.9 s/s` of pool wait in the hot cell and
kernel `system` CPU above `user` CPU. This is a client-policy mechanism,
distinct from the F4 aggregation question. A separately authorized study
should vary `MaxIdleConns`, `MaxOpenConns`, `ConnMaxIdleTime` and
`ConnMaxLifetime` one factor at a time under matched A2 trials, and may
compare direct pooling against an external pooler. Report SQL execution,
backend churn, kernel CPU, pool wait and complete-body latency together,
and preserve regressions. Do not fold pool tuning into F4's A2/A3
contrast, and do not claim a pool result before that study exists.

### Horizontal scale and recovery

Compare one, two, and four replicas at equal total resources and with added
resources in separate comparisons. Inject independently controlled edge and
worker losses, issuer outages, Redis loss, database loss, and reconnection
storms. Reconcile acknowledged writes, restored history and authorized
delivery across recovery, and measure recovery latency.

### Network sensitivity and resource allocation

Vary network latency, jitter, loss and backpressure under controlled
conditions. Study fixed-budget CPU and memory allocations, workload-aware
placement, adaptive replica scaling, queue-driven scheduling and bottleneck
detection and migration. Treat database replication and sharding as separate
extensions with their own correctness and cost baselines.

### Academic research

Preserve the manifests, negative results, workloads and raw artifacts.
Potential questions include where broker savings stop translating to client
latency, how revocation guarantees constrain fanout designs, and when a fixed
resource budget favors horizontal scale. A literature review, appropriate
baselines and sufficient evidence are prerequisites for claims of novelty or
publishability.

## Historical December decision points (Beijing time)

Dec 4: review the F0 demonstration, template and historical report. Dec 5: decide whether a bounded new study is feasible. Prioritize verified authorization and one equivalent end-to-end operation. Do not depend on F4, F5, production integration or AI for the course deadline. By Dec 6: freeze usable evidence. If real-time parity or repeated trials are missing, present standalone F0 as an engineering extension and use the audited historical comparison for measured findings, clearly labeled. Dec 7: reserve for source/figure verification, template transfer, PDF and print preparation, owner teach-back. Dec 8: owner handles PDF and printed submission. Dec 9, 16:10–16:40: owner walks Professor Xingpo Ma through one finding, one alternative explanation, one failure case and the next experiment. These are planning targets.
