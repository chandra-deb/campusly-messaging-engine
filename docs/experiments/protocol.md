# Standalone evaluation protocol • proposed before measurement

F0 collected functional evidence only. F3 must freeze a concrete, revision-specific manifest and get authorization before comparative trials. If the deadline cannot accommodate equivalent operations, report a smaller matched study or use the historical study separately.

| Question | Comparison and prediction | Evidence that would change the interpretation |
| --- | --- | --- |
| Can existing participants continue during issuer failure? | Within A2, stop a separately running test issuer after issuance. Existing send/history and admitted sockets should last up to expiry. Renewal should fail while it is down. | A synchronous dependency, success past expiry, or unauthorized delivery defeats the claim. |
| Does aggregation reduce broker work? | Toggle one verified Go build between one subscription per socket (A2) and one per active room per replica (A3). Predict fewer broker frames for a hot room. | Broker traffic or resource use fails to fall, or fanout tail, leakage, omissions or queue saturation worsen. |
| How does placement change overhead? | Same Go writer, auth, store, payload and client with an in-process call vs an authenticated local RPC to the identical handler. Count the actual calls. | Treat the difference as the cost of that specific hop. It does not isolate every consequence of service separation. |
| Does a second replica isolate gateway failure? | A4 uses two fixed Go replicas, pinned clients across both and the same total CPU/memory budget as one. Kill one replica during writes. | History gaps, wrong audiences, duplicate durable effects or backlog that never drains invalidate correctness. |

Historical A0/B0 and A1/B1 use FastAPI writes, metadata-only socket notifications, Redis and a separate dispatcher. Their 216 existing trials belong to Core's M3 manifest. A2 changes runtime, data model, credentials and process boundaries. A historical-vs-new table describes bundles. Never pool the samples or attribute a difference to decoupling alone.

## Candidate workload and admission

Start with a small crossed matrix: 50/200 connected subscribers, 1/8 rooms at the same *aggregate* 5/20 sends per second, 128/1024 UTF-8 bytes. Assign publishers and subscribers deterministically, using both a hot room and balanced rooms. Publish expected recipients by membership at commit. Freeze whether warm caches and pre-existing history are part of the comparison. Verify rate limits, authentication cost, full-body size, compression, fetch batch size, connection pools, broker configuration, DB durability, replica quotas and queue policy. Document any difference. Pilot for feasibility before freezing. Reduce cells or select a single justified question if time is short.

Use a Go generator with open-loop scheduled arrivals and bounded in-flight work. Record scheduled vs actual send time, skipped/backlogged offers, client CPU/RSS, socket errors and FD usage. A saturated generator changes the offered workload. Mark that run invalid for causal comparison and preserve it. Suggested pilot starts at 30 s warmup, 120 s measurement, 10 s drain, five independently seeded paired repetitions. Freeze actual durations, seeds, shuffled paired order, resource floors and stop rules before measurement. Refuse a cell when its resource floor is breached. Keep every attempt. Run faults separately from steady traffic. Never load a deployed host.

## Observation and analysis

Use one monotonic client clock for scheduled send, actual send, complete HTTP ACK, live hint and authorized body availability. Join by canonical message ID, recipient and sequence. History can race the ACK. Store signed post-ACK intervals and direct send-to-body intervals; percentiles cannot be added. Record offered, started, committed and failed writes plus distinct correct receipts/second, missing, duplicate and wrong-room events. Report out-of-order observations separately from canonical sequence violations. Track live vs recovered delivery and count messages still missing after drain. Disclose successful-request conditioning and timeouts.

Sample application, DB, Redis and generator CPU, interval/peak RSS and per-connection incremental memory, database lock waits, outbox oldest age/depth, publish attempts, subscription count, broker/network bytes, queue high-water mark, saturation and disconnects. Define whether resource limits include infrastructure, generator and load balancer. Measure idle baseline. Document clock domains for server-side spans. Avoid subtracting clocks from different machines.

Plot per-trial p50/p95/p99 and cell variation, paired deltas and success denominators. Report nearest-rank sample sizes and flags for unstable tails. Never pool repeated deliveries as independent experiments. Check functional parity before timing. Include recovery time from fault injection to first successful permitted action and to complete history catch-up. Redis disconnect, service restart, issuer outage, interrupted commit response and stalled reader each require a healthy control client.

## Freeze and retention

Commit manifest, generator and analysis revisions before collecting comparison data. Record CPU/OS, Go/dependency versions, container digests, quotas, network topology, service flags, schema, pool sizes, scheduling, seed, payload definition, timing windows, background load and workload budget. Use one immutable directory per attempt containing manifest hash, raw timestamps, counters, command, exit status and failures. Keep private credentials and real content out. A Python analysis must regenerate every table/figure from that directory. Report items cite run IDs, Git SHAs, raw files, script and figure filenames. A failed pilot informs the next manifest and never disappears from the ledger.
