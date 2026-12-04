# Design and Experimental Evaluation of a Standalone Real-Time Messaging Infrastructure: Service Decoupling, Resource Efficiency, and Failure Isolation

Living technical report, F0. The December 2026 submission requires a later evidence and formatting review.

## Abstract

Moving a WebSocket listener into a separate process changes where connections terminate. A sender can still lose the ability to commit messages when the business application stops. This study separates those two architectural decisions. The prototype owns a PostgreSQL database, verifies signed credentials locally and records a message and its pending event in one transaction. Local tests exercise concurrent retries, access denial and recovery with synthetic participants. Live delivery, sustained throughput and replica behavior remain research questions. The historical gateway experiment supplies a comparison design and an independent coursework fallback.

## Motivation, problem and research questions

Campusly already manages identities, organizations and activities. Coupling ordinary conversation history to the availability of those workflows makes the messaging failure boundary hard to reason about. Moving persistence to Go also changes the runtime, data model and call path. A faster end-to-end result alone could not identify which change caused it.

We ask three questions. Which authenticated operations survive an issuer or broker outage, and for how long? At equivalent complete-message availability, what resource and latency costs change when connections share a broker subscription? Under contention or a failed response, does recovery preserve membership, sender identity and sequence? F0 contributes an executable service boundary and tests of its durable invariants. Optimization and comparative results are pending.

## Background and prior architecture

The historical B0 used FastAPI for writes and sockets. B1 moved socket termination to Go while retaining the FastAPI write path. On the feature checkout at 46f25b7, docs/experiments/m3/results/trials.csv contains 216 historical trial records and paired.csv contains 108 pairs. The original draft reports a lower summed application-process RSS for B1 in every pair. Its heaviest two-room 1-KiB condition still took seconds at HTTP acknowledgement. The design used three-second shared-host bursts and metadata notifications. A receipt did not establish the time by which the client had fetched the full text. The first B0 failure attempt recorded a timeout during Redis restart. Keep those qualifications with any historical figure. The original data, scripts, plots and report remain in Core.

Variation in end-to-end response time warrants measuring the tail as well as the median. Dean and Barroso discuss this in large distributed services. Campusly is smaller, so their results motivate a metric without supplying a performance prediction. See reference 1.

## Requirements, architecture and trust

```mermaid
flowchart LR
    I["Core / trusted issuer"] -. "scoped bearer credential (future adapter)" .-> P["Human, agent or service"]
    P -->|"v1 HTTP"| M["Messaging Go API"]
    M -->|"one transaction"| D[("Messaging PostgreSQL")]
    D -. "pending outbox" .-> W["Future publisher"]
    W -.-> R["Redis"]
    R -.-> S["Authorized sockets"]
    D -. "future acknowledged subscription" .-> A["AI consumer"]
```

The implemented request path ends in Messaging's own database. Locally generated credentials stand in for Core issuance. One configuration pins the issuer, application, strict single audience (`campusly-messaging-v1`), bounded five-second clock-skew leeway within the ten-minute maximum lifetime, and verification keys. Human and machine identity use an explicit kind; matching the same subject string does not make an agent a human, and neither humans nor agents can provision conversations even if granted the `provision` scope. Messaging independently checks membership on every read and send. A service provisioner can create conversations but must independently qualify to read them. Compromise of a trusted issuer, or an overprivileged provisioner, is outside this trust guarantee. A disabled upstream account can retain access for the rest of its token lifetime. See reference 2 and the [protocol](../contracts/protocol.md).

## Persistence and consistency

The server verifies database reachability and schema compatibility at startup before listening, and serializes sends on the conversation row. Inside the transaction it locks the `conversations` row first (`FOR UPDATE`), then checks current membership in a fresh statement snapshot—preserving a `conversations -> members` lock order against concurrent member removal under PostgreSQL `READ COMMITTED`—before checking the sender's previous key, allocating a sequence and inserting the message and event. A replay with matching text reads the stored canonical response. A conflicting replay fails. Failed outbox insertion aborts the message and sequence advance. PostgreSQL row locking makes the critical section easy to inspect and may become expensive in a hot room. History uses a single membership-scoped statement and an exclusive sequence cursor. See reference 3.

## Real-time delivery and agent consumption

A committed pending event allows a worker to pick up work after an API restart. It has no delivery deadline in F0. A Redis publish can reach zero listeners, and disconnected readers can miss notifications. The proposed socket protocol combines bounded queues with authorized history fetch and replay. Agent jobs need acknowledgements, access checks, retry and retention. Treating a live notification as proof of either user consumption or successful agent action would hide real loss. See reference 4.

## Implementation and functional observations

A local Compose network contains the API, a migration command and PostgreSQL. The API image contains only the binary and receives public verification keys. Core, an AI service and a broker are absent from the lab. An authenticated service provisions DMs using typed subjects. Each participating client presents its own credential. Neither operation needs Campusly business data.

Concurrent requests with one sender/key returned the same ID and sequence. Distinct concurrent sends produced contiguous sequence values. In a real PostgreSQL `READ COMMITTED` blocking-barrier test, a concurrent `Send` waited behind a transaction holding `FOR UPDATE` on the conversation while deleting the sender's membership, then failed with `404` and committed zero message or outbox rows. A constraint deliberately rejecting an outbox insert produced a storage error and empty history. After removing the constraint, retry produced sequence 1. An API restart retained that result with the database running. Additional real-database checks confirmed the startup compatibility gate refuses to start on an unsupported schema version or unreachable database without leaking credentials, concurrent migrators race cleanly on both empty and initialized databases, legacy pre-hardening `schema_versions` tables backfill their SHA-256 checksums, and strict single-audience and non-service provisioning restrictions hold across the HTTP boundary. These are correctness observations on the [F0 verification run](../engineering/evidence/F0.md). They imply neither a latency target nor recovery from a lost database volume.

## Experimental methodology and results

The [proposed protocol](../experiments/protocol.md) specifies open-loop arrivals, paired trials, a full-body availability end point and parallel resource accounting. Within-Go controls separate subscription aggregation and an extra communication hop from language changes. F3 must freeze a manifest before measurements. **PENDING** — A2/A3/A4 comparisons, sustained rates, p50/p95/p99, CPU/RSS, broker traffic, queue saturation, backlog and recovery durations. No standalone performance figure exists at F0.

## Bottlenecks, failures and discussion

The per-conversation lock is a candidate for contention. The outbox can grow until it exhausts capacity without a drainer and retention policy. Per-socket Redis subscriptions could amplify broker traffic, especially for a hot room. Each is a hypothesis with a planned observable. The only restart exercised here is the API with durable storage retained. F0 demonstrates messaging operations with Core absent from startup. A timed mid-session Core outage with renewal attempts and sockets is a separate F5 test.

## Threats to validity and future work

All F0 identities are synthetic and the environment uses local networking. There is one API process. A real issuer adapter, revocation propagation, slow consumers, broker failures, multiple replicas, real mobile recovery and user behavior need different checks. The historical trial generator and active-connection distribution constrain historical comparisons. The publication literature has not been systematically reviewed. F1 closes membership lifecycle and provisioning retry gaps. F2 adds live transport. F3–F5 address instrument validity, controlled fanout and fault isolation.

## Conclusion

A human or agent can send a durable message without a running Campusly Core, and another authorized participant can recover it through history. The founding implementation gives that statement a reproducible test. Whether the standalone design improves resource efficiency or live-message availability remains open.

## References

1. Jeffrey Dean and Luiz André Barroso. *The Tail at Scale*. Communications of the ACM 56 (2013), 74–80. [Authors’ publication page](https://research.google/pubs/the-tail-at-scale/)
2. Y. Sheffer, D. Hardt and M. Jones. *JSON Web Token Best Current Practices*, RFC 8725 (2020). [RFC Editor](https://www.rfc-editor.org/rfc/rfc8725)
3. PostgreSQL Global Development Group. *Explicit Locking*, PostgreSQL 15, §13.3. [Manual](https://www.postgresql.org/docs/15/explicit-locking.html)
4. Redis. *Redis Pub/Sub*, delivery semantics. [Documentation](https://redis.io/docs/latest/develop/pubsub/)

## Reproducibility and coursework appendix

Start with [README](../../README.md) and the revision, commands and failure record in [F0 evidence](../engineering/evidence/F0.md). For historical claims use Core at 46f25b7, docs/experiments/m3/manifest.json, raw/, analyze.py, results/ and docs/reports/CLOUD_REPORT_DRAFT.md. Do not relabel its figures as standalone findings.

Two local copies of Final_Report_Template.docx (November and December) have identical SHA-256 9e66fecf13320392efa7172066765e32489c9845712f46f4face80fef37ef008 and identify Introduction to Cloud Computing. The template contains a cover, abstract, keywords, numbered citations, a reference list, captions below figures and above tables. Its example year, class and bibliography are placeholders. The template does not specify a minimum page count or submission channel. The owner supplied the December 8 PDF and print deadline. Verify the current course notice for the remaining rules before final assembly. This Markdown is the research source; template transfer, rendered PDF inspection, printing and submission remain pending.
