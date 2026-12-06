# Chapter 6 • Measuring one conversation across many machines

Companion to [F3.2](../handoff/F3.2.md) and the
[experiment workspace](../experiments/f3.2/README.md).
The lab is in preparation. Reproduce the functional checks before
interpreting performance.

## When a convincing graph is wrong

Imagine that each of eight rooms commits its first message. A reader in
room six sees a notification with sequence 1, fetches room six's history,
and obtains its correct first message. A counter reports success. Now
suppose the notification actually named room one. The authorized history
read still returned the right body, but the edge's live delivery contract
would have been broken. It takes a room check before the fetch and an
independent canonical-body audit to distinguish those two runs.

The other easy mistake is to use the outbox host's publication time as
the reader's start and subtract it from the generator's monotonic clock.
The numbers look precise. Their clocks have no common origin. The
complete-body interval begins and ends in the generator. Host counters
and network probes each carry their own clock domain.

```mermaid
sequenceDiagram
    participant G as Client generator clock
    participant A as Go API
    participant D as PostgreSQL
    participant W as Outbox worker
    participant R as Redis
    participant E as Go edge
    G->>A: Open-loop scheduled POST
    A->>D: Lock room, authorize, commit message and outbox
    par Sender response
        A-->>G: Canonical ID and sequence
    and Live hint
        W->>D: Claim eligible committed event
        W->>R: Publish Hint v1
        R-->>E: One frame per active A2 subscription
        E->>D: Revalidate current membership
        E-->>G: Authorized WebSocket hint
    end
    G->>A: GET history after applied cursor
    A->>D: Authorize and read one history snapshot
    A-->>G: Canonical body page
    Note over G: Apply contiguously before cutoff<br/>Subtract scheduled time on this clock
```

## Evidence rules

| Observation | Reconcile it with |
| --- | --- |
| Scheduled offer | Frozen aggregate schedule, room assignment and body digest |
| Write ACK | Room, sequence and identity in independently fetched canonical history |
| Redis subscription | Ready socket and correct room at the sampling point |
| Incoming broker frame | Publish acknowledgements, retries and observed edge ingress |
| Recipient body | Canonical message ID, actual body digest, expected room and exact reader |
| Timeout or missed body | Fixed drain cutoff and a separate post-run audit |
| Run-level percentile | The count of correct observations and an independent trial ID |

```mermaid
stateDiagram-v2
    [*] --> Prepared
    Prepared --> Ready: All planned authorized readers
    Ready --> Warmup
    Warmup --> Measure
    Measure --> Drain: Scheduled measurement end
    Drain --> Reconcile: Absolute cutoff
    Reconcile --> Preserved
    Prepared --> Preserved: Failure
    Ready --> Preserved: Failure
```

## Read the code in this order

1. [internal/storage/messages.go:31](../../internal/storage/messages.go#L31)
   owns the conversation lock, authorization and atomic outbox insert.
   At line 77 the history query combines membership and result page in
   a snapshot. Explain which SQL check can become busy in a read-heavy
   trial and what those timings can establish.
2. [internal/outbox/worker.go:216](../../internal/outbox/worker.go#L216)
   moves the leased event through publish and mark. Follow the response
   count and contrast a successful publish with a verified WebSocket write.
3. [internal/edge/session.go:171](../../internal/edge/session.go#L171)
   opens admission. Trace the two membership checks around subscription
   and then find the per-dispatch validation. The target of F4 is the
   Redis subscription lifetime; these authorization checks remain part
   of the path.
4. [internal/f3/trial.go:25](../../internal/f3/trial.go#L25) keeps the
   reader fleet and sender together. Compare the readiness barrier, the
   global in-flight cap, and the measurement and drain clock markers.
5. [sdk/python/messaging.py:737](../../sdk/python/messaging.py#L737)
   implements cursor and reconnect behavior in `RoomSyncer`. Inspect
   how it reconciles a metadata hint with canonical history and then
   compare that contract with the Go research client.

## Local drills

1. With the repository toolchain on PATH, run
   `scripts/f3.2/verify_functional.sh`. It creates a disposable,
   loopback-bound Compose project and uses eight readers. Locate
   `raw/writes.jsonl`, `raw/recipients.jsonl` and
   `raw/canonical.jsonl` by run ID. Pair identical offer indices
   across C and D. Count how many distinct room-sequence combinations
   contain sequence 1 and why sequence alone would lose evidence.
2. Copy one sealed functional run into a scratch directory for a
   drill. Edit one recipient's digest in the copy. First verify that
   `sha256sum -c checksums.sha256` catches the changed file. Then run
   the analyzer against the scratch copy and locate its correctness
   classification. Repeat by deleting one recipient line. Preserve the
   original run and its checksums.
3. In a fresh disposable Compose project, use the existing local
   broker-outage integration scenario in `make verify`. Explain which
   client can still read committed history during the outage and what
   an absolute measurement deadline would record.

## Walkthrough questions

- Why can Cell D complete fewer recipient bodies at the same offered
  write rate even if every expected body arrives?
- When can an authorized history response arrive before the writer
  receives the ACK?
- How would we distinguish fewer Redis frames from fewer membership
  checks, and what does unchanged body latency imply about each claim?
- A provider reports four vCPUs and a Redis process is capped at one
  CPU. Which denominator belongs in the resource table? What evidence
  would reveal throttling or noisy neighbors?
