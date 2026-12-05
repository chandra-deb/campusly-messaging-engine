# F3.1 record schema

Status: **FROZEN for the F3.1 manifest; implemented and measured; see the
[F3.1 evidence](../../engineering/evidence/F3.1.md).** Every raw record is one
JSON object per line (JSONL, optionally gzipped). The analysis joins on
`(run_id, rep, room_id, seq, recipient)` and never substitutes one clock domain
for another. The F4+ harness uses one fetch record per HTTP request and sets
`hint_ns` only on the message whose own hint triggered the fetch; F3.1 raw
predates that correction.

## Common rules

- `v` is the schema version, currently `1`.
- `type` is one of `write`, `fetch`, `recipient`, `metric`, `event`.
- `run_id` is the immutable run directory name. `rep` is the independent seeded
  repetition, `0..N-1`.
- All client timestamps are **absolute `CLOCK_MONOTONIC` nanoseconds** on the one
  measured host. They are integers, comparable across the generator and reader
  processes, and are never wall-clock or serialized `time.Time` values.
- Server timestamps such as PostgreSQL `statement_timestamp()` and Hint
  `created_at` are recorded separately and labelled. They are diagnostics, not
  the primary latency clock.
- No token, credential, message body, subject, app name, room name, channel or
  raw database/broker error appears in a record. Room IDs are synthetic UUIDs.
- A malformed line is an analysis error. A missing, duplicated or extra record
  is a reported result, not silently smoothed away.

## `write` — one per scheduled send

```json
{"v":1,"type":"write","run_id":"f3.1-baseline","rep":0,"seed":42,"room_id":"00000000-0000-0000-0000-000000000001","seq":1,"message_id":"00000000-0000-0000-0000-000000000101","client_key":"f31-0-1","scheduled_ns":1000,"send_start_ns":1001,"ack_ns":1010,"status":201,"body_bytes":256,"recipients":2,"error":""}
```

| Field | Meaning |
| --- | --- |
| `seed` | Repetition seed used for the arrival schedule and payload choice. |
| `room_id` | Synthetic conversation UUID from the manifest. |
| `seq` | Canonical message sequence returned by the ACK; `null` on failure. |
| `message_id` | Canonical message UUID returned by the ACK; `null` on failure. |
| `client_key` | Unique idempotency key for this scheduled write. |
| `scheduled_ns` | Generator's intended send time. Headline interval starts here. |
| `send_start_ns` | Actual start of the HTTP send request. Secondary interval starts here. |
| `ack_ns` | Time the sender finished reading the HTTP response. |
| `status` | HTTP status code; `0` if no response. |
| `body_bytes` | UTF-8 payload size selected for this write. |
| `body_sha256` | Optional SHA-256 of the UTF-8 body, used by the Python parity check. |
| `recipients` | Expected reader count from the manifest at send time. |
| `error` | Sanitized error category, empty on success. |

## `fetch` — one per history-fetch attempt

```json
{"v":1,"type":"fetch","run_id":"f3.1-baseline","rep":0,"room_id":"00000000-0000-0000-0000-000000000001","seq":1,"recipient":"human:r1","attempt":1,"after":0,"start_ns":1006,"end_ns":1008,"status":200,"pages":1,"messages":1,"max_seq":1,"error":""}
```

| Field | Meaning |
| --- | --- |
| `seq` | Message sequence this fetch was trying to obtain. |
| `recipient` | Reader identity from the manifest. |
| `attempt` | 1-based attempt for this `(message, recipient)`. |
| `after` | Exclusive cursor sent to `GET .../messages?after=`. |
| `start_ns` / `end_ns` | Fetch start and full response read, monotonic ns. |
| `status` | HTTP status; `0` if no response. |
| `pages` | Number of HTTP pages in this attempt. |
| `messages` | Number of messages returned across the pages. |
| `max_seq` | Highest `seq` returned, or the cursor if empty. |
| `error` | Sanitized error category, empty on success. |

A `200` attempt with `messages == 0` that is followed by a successful attempt is
reported as `missing_fetch`. A multi-page catch-up is visible through `pages`
and the number of `fetch` records.

## `recipient` — one per expected `(message, recipient)` completion

```json
{"v":1,"type":"recipient","run_id":"f3.1-baseline","rep":0,"room_id":"00000000-0000-0000-0000-000000000001","seq":1,"recipient":"human:r1","hint_ns":1005,"applied_ns":1009,"status":"ok","fetch_count":1,"hint_before_ack":true,"error":""}
```

| Field | Meaning |
| --- | --- |
| `hint_ns` | Hint receive time, monotonic ns; `null` for a scheduled catch-up. |
| `applied_ns` | First time the body was applied contiguously; `null` if not complete. |
| `status` | `ok`, `missing` or `error`. |
| `fetch_count` | Number of fetch attempts that contributed to this completion. |
| `hint_before_ack` | True when `hint_ns < write.ack_ns`; recomputed by analysis. |
| `error` | Sanitized error category, empty on success. |

The expected recipient set comes from `manifest.rooms[].readers`. The reader
does not need to emit a `missing` record for every absent completion; the
analysis computes `expected - observed`. If it does emit one, it must carry
`status="missing"` and a `null` `applied_ns`.

## `metric` — sampled operational counters

```json
{"v":1,"type":"metric","run_id":"f3.1-baseline","rep":0,"t_ns":5000,"source":"edge","name":"messaging_ws_hints_sent_total","value":123,"container":"edge","detail":""}
```

`source` is `api`, `worker`, `edge`, `postgres`, `redis`, `container`,
`generator`, `reader` or `host`. `name` is the exact metric or statistic name.
`value` is numeric. `container` is set for Docker statistics. No labels are
carried beyond the source and container role; no app, room, subject or error
string is allowed.

## `event` — run lifecycle and failures

```json
{"v":1,"type":"event","run_id":"f3.1-baseline","rep":0,"t_ns":0,"event":"run_start","detail":{}}
```

The generator writes `raw/generator-events.jsonl`; the readers write
`raw/reader-events.jsonl`. The split prevents two concurrent processes from
truncating or interleaving one event file.

Fixed events include `run_start`, `warmup_end`, `measure_start`, `measure_end`,
`drain_end`, `socket_reconnect`, `send_error`, `fetch_error`, `analysis_error`
and `resource_floor_breach`. `detail` is a small object with sanitized fields.

## Python parity records

`raw/python-parity.jsonl` holds one record per message applied by the five
reference `RoomSyncer` clients:

```json
{"v":1,"type":"python_parity","run_id":"f3.1-baseline","rep":0,"room_id":"...","reader":"human:py01","seq":1,"message_id":"...","applied_ns":0,"body_bytes":256,"text_sha256":"..."}
```

`scripts/f3.1/check_parity.py` compares these records to the canonical writes
by `(run_id, rep, room_id, seq)` and verifies the message ID, body size and body
SHA-256. This is a reference-SDK parity subset; it never enters the headline
latency table.

## Analysis joins and flags

- Key: `(run_id, rep, room_id, seq, recipient)`.
- Message cluster: `(run_id, rep, room_id, seq)`.
- `missing`: expected key absent from `recipient`.
- `duplicate`: the same key appears more than once; the first record is kept.
- `extra`: observed key not in the manifest's expected set.
- `fetch_mismatch`: `recipient.fetch_count` differs from the number of `fetch`
  records for that key.
- `missing_fetch`: a `200` fetch with zero messages followed by a later
  successful attempt.
- `hint_before_ack`: `hint_ns < write.ack_ns`.
- `underpowered`: the completion count is below the manifest's
  `analysis.p99_min_completions`.
- `error`: a non-`ok` recipient status, a non-`200` fetch, or a missing ACK
  field needed for the interval.
