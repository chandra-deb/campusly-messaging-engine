# Shared `/v1` compatibility fixtures (Schema v6)

This directory is the language-agnostic compatibility corpus for the messaging
engine HTTP `/v1` contract, WebSocket Hint v1 frames, pure-JS validation
primitives, and deterministic `RoomSyncer` traces. It is executed by both the
Python reference SDK (`sdk/python/messaging.py`) and the TypeScript SDK.

## Format v1

- `manifest.json` is the entry point:
  - `"format": 1` is the fixture schema revision.
  - `"schema_version": 6` is the engine Schema version (the Go
    `MinSupportedVersion`/`MaxSupportedVersion` pair are `6`; OpenAPI
    `info.version` stays `1.0.0`).
  - `"operations"` lists the exact 31 `operationId`s from `api/openapi.yaml`
    for `/v1/*` routes, excluding the unauthenticated `/healthz`, `/readyz` and
    `/metrics` operations: the 20 F0–F7.2b operations plus the 11 F8
    `/v1/subscriptions*` operations.
  - `"files"` lists every fixture JSON file relative to this directory. Every
    listed file must exist and every fixture JSON file in this directory must
    be listed.
- All fixtures are UTF-8 JSON. No fixture stores wire integers as JSON numbers
  in the fixture file itself unless the number is bounded and safe for every
  loader.

### Raw `body_text` rule (int64 precision)

HTTP response bodies, WebSocket frame texts, and integer probe payloads are
stored as raw JSON **strings** named `body_text` / `frame_text` / `raw_json` /
`value`, never as pre-parsed JSON values. A JS/TS fixture loader therefore
never runs `JSON.parse` on the fixture file's wire payloads before handing them
to the SDK, so values such as `9007199254740993`, `9007199254740992` and
`9223372036854775807` reach the SDK as their exact original decimal digits and
safe-integer / byte-level parsing can be tested without loader precision loss.

## SDK tagging and non-silent gap reporting

Every vector, trace, and frame record carries an explicit `"sdks"` array:

- `["python", "ts"]` — executed by both runners.
- `["python"]` — executed only by the Python runner.
- `["ts"]` — executed only by the TypeScript runner.

Unknown SDK tags are a hard failure in both runners. Each runner executes every
entity whose `sdks` array contains its own tag and must print a non-silent gap
report of skipped entities. The Python runner prints:

```
[python fixtures] executed=X skipped_ts_only=Y ids=[...]
```

where `ids` lists every skipped `["ts"]` entity id. The TypeScript runner prints
its executed/skipped counts and lists skipped `["python"]` ids; it asserts that
only `python`-only entities are skipped and that every `ts`-tagged entity
executes. Skips are never silent and no tagged entity may be silently omitted.
F8 adds `["python"]`-only entities because the TypeScript SDK only bumps
`SCHEMA_VERSION = 6` (without durable-consumer client methods):

- `http/subscriptions.json`: all 11 F8 `/v1/subscriptions*` operations and their
  error mappings.
- `http/errors.json` F8 error vectors (`error_cursor_expired`,
  `error_lease_lost`, `error_not_quarantined`) use client methods that exist
  only in the Python SDK.

TS-only entities in F7.2a are:

- `http/auth_retry.json`: Python `Client` has no `TokenManager` and performs no
  automatic `401 invalid_credential` retry; `sdk/python/messaging.py` stays
  unchanged in F7.2a.
- `http/operations.json` omit-`limit` vectors for the seven paginated endpoints
  (`op_*_omit_limit_ts`): Python `Client` always emits `limit=50` by default, so
  these TS-only vectors assert that TS omits `undefined` query parameters.
- One `http/errors.json` vector (`error_json_non_string_error_ts`): TS rejects a
  JSON error envelope whose `"error"` value is not a string as `http_error`.
  The reference Python `Client.request` passes the raw JSON value through
  (`sdk/python/messaging.py:98-103`); keeping Python unchanged means this
  normalization is a TS-only vector.
- `json/metadata.json` and `json/text.json`: pure-JS/strict validation
  primitives (canonical metadata bounds and UTF-16/UTF-8 byte counting).
- TS-first `sync/*.json` traces: cold-reload tail-probe healing, cursor-ahead
  halting, opaque `1006 opened:false` HTTP probes, six-times degraded
  `ws_handshake`, and three consecutive `4401` `AuthRejectedError` loop breaker.

## OpenAPI 31-operation coverage gate

Both runners mechanically parse `api/openapi.yaml` with only their standard
library (no YAML dependency), extract every `operationId` under a `/v1/*` path
(excluding `/healthz`, `/readyz`, `/metrics`), and assert:

1. `set(manifest["operations"])` has exactly 31 entries and equals the parsed
   `/v1` operation set.
2. Every manifest operation is covered by at least one vector in
   `http/operations.json` (the 20 F0–F7.2b operations) or
   `http/subscriptions.json` (the 11 F8 operations). A vector's
   `openapi_operation` field overrides its `operation` field for this gate; only
   `getHistoryMessages` uses the override to map to OpenAPI `getHistory`.

## `http/operations.json`

Each vector:

```json
{
  "id": "...", "sdks": ["python", "ts"],
  "operation": "provisionConversation",
  "openapi_operation": "getHistory",
  "args": { "...": "operation arguments, snake_case" },
  "request": {
    "method": "POST",
    "path": "/v1/conversations",
    "query": [["limit", "50"]],
    "body": "empty" | { "json": { ... }, "absent_keys": ["..."] }
  },
  "response": { "status": 200, "headers": { ... }, "body_text": "..." },
  "result": { ... },
  "result_python": "..."
}
```

- `operation` is the client method operation name. `getHistory` is the
  `HistoryResponse` envelope; `getHistoryMessages` is the list-returning
  operation mapped to OpenAPI `getHistory` (`request.path` is the same
  `/messages` route; `result` is the `Message[]` list).
- `provisionConversation` has `result` `{"id": "..."}` and `result_python` the
  bare ID string, because Python `Client.provision` unwraps `["id"]`. All other
  vectors use `result` for both SDKs (or `result_python` when needed).
- `args` keys map directly to request/query/body fields; an omitted optional
  key must be omitted on the wire. `absent_keys` lists keys that must not
  appear in the serialized JSON object. Explicit `""`, `0`, `[]` and `{}`
  present in `args` travel unchanged.
- `request.query` is an ordered list of decoded `[key, value]` string pairs.
  Query key order is fixed: `limit`, `cursor`, then `kind`/`admission`; for
  history `limit`, `after`, `before`.
- Shared `["python", "ts"]` paginated vectors always pass an explicit `limit`
  because Python `Client` always emits `limit=50` by default. Each paginated
  endpoint also has a `["ts"]` vector that omits `limit` (and other optionals)
  with `request.query: []`, asserting TS omits `undefined` query parameters.
- Path segments are percent-encoded with the RFC 3986 unreserved set
  (`A-Z a-z 0-9 - . _ ~` only), matching Python `quote(s, safe="")`. Vectors
  include `/`, `%`, space, `?` and `#` in `conversation_id` and `invite_id`.
- `request.body: "empty"` asserts a zero-byte request body for all GETs and all
  seven empty-body POST operations: `joinOpenGroup`, `leaveGroup`,
  `deleteGroup`, `redactMessage`, `revokeInvitation`, `acceptInvitation`,
  `declineInvitation`. Python `Client` still sets `Content-Type:
  application/json` on empty POSTs; the Python runner asserts zero bytes only
  and does not fail Python on that header. TS omits `Content-Type` when body is
  `null`.
- The runner drives the real Python `Client` against a fake opener, compares
  method, path, decoded query order, JSON body (exact object equality plus
  `absent_keys`), and the SDK return value.

## `http/subscriptions.json` (`["python"]` vectors)

Every vector is `["python"]`-tagged and exercises the 11 F8
`/v1/subscriptions*` `Client` methods through explicit `token` arguments
(`args.token`). Each vector has the same request/response shape as
`http/operations.json`, plus either `result` (success vectors) or `expect`
(`{"status", "code"}` error vectors). Coverage includes:

- `createSubscription`: empty `{}` defaults with every optional key in
  `absent_keys`, full explicit configuration, and `409 key_conflict`.
- `listSubscriptions`, `getSubscription` (including percent-encoded path
  segments and cursor watermarks with `cursor_expired: true`),
  `deleteSubscription` (zero-byte POST -> `204` / `None`), `403 scope_denied`,
  `404 unavailable`.
- `leaseDeliveries`: empty `{}` defaults, explicit `limit`/`visibility_ms`,
  hydrated normal message, lifecycle `target_principal`, redacted tombstone with
  no redacted fields, `has_more: true`, and `410 cursor_expired`.
- `ackDeliveries`: `items` batch with `acked`, `already_acked` and `lease_lost`
  per-item results.
- `nackDelivery`: omitted `action` defaults, explicit `retry` with
  `retry_after_ms`/`error_code`, explicit `quarantine`, and `409 lease_lost`.
- `extendDelivery`: omitted and explicit `visibility_ms`.
- `listQuarantine`: `limit` + `cursor` query order, omitted-parameter no-query
  request, and `409 not_quarantined` on requeue.
- `requeueDelivery`: zero-byte POST -> `204` / `None` including percent-encoded
  `event_id`.
- `resetSubscription`: `head` and `join_floor` reset `Subscription` responses.

Python maps `409 lease_lost` to `LeaseLostError`, `409 not_quarantined` to
`NotQuarantinedError` and `410 cursor_expired` to `CursorExpiredError`, all
subclasses of `MessagingError`.

## `http/errors.json`

Vectors cover all 18 documented wire error codes:

`invalid_request`, `invalid_credential`, `scope_denied`, `forbidden`,
`unavailable`, `method_not_allowed`, `key_conflict`, `last_manager`,
`already_member`, `invite_pending`, `invite_accepted`, `recall_window_expired`,
`reply_target_not_found`, `mention_not_member`, `storage_unavailable`,
`lease_lost`, `not_quarantined`, `cursor_expired`.

Plus: unknown error code pass-through (`418 {"error":"future_custom_code"}`),
non-JSON `502` HTML body, empty `502` body, JSON without `"error"` key, and
JSON with non-string `"error"` (TS-only; see gap policy). All fallbacks except
the pass-through produce `MessagingError` with `code = "http_error"`. A Python
vector must raise `MessagingError` with exact `(status, code)`.

## `http/auth_retry.json` (TS-only)

All vectors are tagged `["ts"]`. Each vector describes a deterministic
`TokenManager` + `MessagingClient` HTTP harness:

- `concurrent: 1` is one request; `concurrent: 3` issues three simultaneous
  requests that each first receive `401`.
- `provider_tokens` is the sequence of token records `{sub, iat, exp, sig}`
  returned by the token provider (the token identity is derived from the record;
  identical records are the same credential). `provider_calls` counts provider
  invocations. A 600s lifetime (`exp - iat = 600`) is valid.
- `responses` is the ordered queue of HTTP responses consumed across all HTTP
  attempts (for `concurrent: 3`, the first three are `401` and the final three
  are `200`). Each is `{status, body_text}`.
- `expect` asserts `ok`, `http_calls`, `provider_calls`, optional `result_seq`
  (the `seq` field of a returned `Message`, e.g. `sendMessage`), and on failure
  `error_type` (`MessagingError` or `StaleTokenError`), `status`, `code`.
- Vectors cover: single-refresh retry on GET and on `sendMessage` mutation;
  401 twice stops after one retry; concurrent 401 CAS dedup (provider called
  twice total, all three succeed); provider returning the identical rejected
  token throws `StaleTokenError` with no second HTTP call; `403 scope_denied`
  no retry; `503 storage_unavailable` no retry.

## `json/integers.json`

Each vector has raw `body_text` JSON and a `context`, `field` pair. Body shapes
by context:

- `message`: one `Message` response object (parsed via `sendMessage` style flat
  response). `field: seq` also exercises Python `RoomSyncer._message_seq`;
  `field: reply_to_seq` exercises Python `Client.request` flat parsing.
- `history`: `HistoryResponse` `{"messages":[],"last_seq":<value>}` for
  `getHistory`.
- `read_state`: `ReadState` with `read_seq` probed.
- `inbox`: `InboxPage` with one `InboxConversation` whose `unread_count` is
  probed.
- `hint`: a complete Hint v1 frame text whose hint `seq` is probed via
  `LiveSubscription.recv_hint`.

Values tested for each field: `0`, `1`, `9007199254740991`, `9007199254740992`,
`9007199254740993`, `9223372036854775807`, `9223372036854775808`, `-1`, `1.0`,
`"1"`, `true`.

- `expect_python`: `{"ok": bool, "value"?: int}`. `ok` is whether the Python SDK
  path accepts the payload; `value` is present only when the accepted parsed
  value is a Python `int` (not a bool). Python `Client.request` performs no wire
  DTO validation (so flat contexts accept `1.0`, `"1"`, `true` and arbitrary
  precision ints, omitting `value` for non-int types); `RoomSyncer._message_seq`
  accepts positive Python ints (including `2^63` or larger) and rejects `0`,
  negatives, floats, strings and bools; `LiveSubscription.recv_hint` requires a
  positive int in `[1, 2^63-1]`.
- `expect_ts`: `{"ok": bool, "value"?: int, "error_code"?: ...}`.
  `error_code` is `"unsafe_integer"` for integer tokens outside
  `[-2^53+1, 2^53-1]`, `"invalid_frame"` for Hint frame field errors, and
  `"invalid_response"` for HTTP response DTO errors. `0` is valid for
  `last_seq`, `read_seq`, `unread_count`; `seq`/`reply_to_seq` require `>= 1`.
  `1.0` is rejected as an invalid non-integer token on int64 fields.

## `json/metadata.json` (TS-only)

Matches `internal/storage/metadata.go` exactly:

- Top-level value must be a JSON object; top-level `null`, arrays, strings,
  numbers and booleans are rejected. Nested `null` values are allowed.
- Canonical encoding: compact JSON, object keys sorted bytewise by UTF-8
  bytes, no HTML escaping (raw `<`, `>`, `&`, `/`), raw UTF-8 for non-ASCII
  including astral code points, `"` and `\` escaped, `\b` `\f` `\n` `\r` `\t`
  named escapes, other C0 controls as lowercase `\u00xx`, `-0` canonicalizes to
  `0`.
- Bounds: maximum canonical size 4096 UTF-8 bytes; depth `<= 6` (top-level
  object is depth 1); `<= 64` total keys; key length `1..64` UTF-8 bytes;
  array length `<= 64`; `<= 128` total nodes (each value counts as one node,
  including objects, arrays, the top-level object and scalars; keys do not);
  integers must match `^-?(0|[1-9][0-9]*)$` and be in
  `[-9007199254740991, 9007199254740991]` (no fractions/exponents).
- Rejects: raw NUL, `\u0000`, lone high/low surrogates and unpaired surrogate
  sequences (valid high+low pairs are accepted and emit 4-byte UTF-8),
  duplicate keys (including escaped duplicates), insufficient/malformed JSON.
- `expect.ok: true` carries exact `canonical_json` and `canonical_bytes`
  (`len(canonical_json.encode("utf-8"))`); rejected vectors have `ok: false`.

## `json/text.json` (TS-only)

Each vector supplies either `text` or UTF-16 `code_units`, optionally repeated
`repeat` times (default 1). `expect.utf8_bytes` is the SDK's
`utf8ByteLength` (a lone UTF-16 surrogate counts as 3 bytes, matching Go's
U+FFFD replacement; a valid surrogate pair counts as 4 bytes). `expect.valid_message_text`
requires non-empty, not whitespace-only, no NUL code unit, and
`1 <= utf8_bytes <= 8192`. Vectors cover ASCII, 2/3/4-byte UTF-8, 8192 vs 8193
ASCII, 2048 vs 2049 astral characters, lone surrogate, surrogate pair, empty,
whitespace-only, and NUL.

## `json/timestamps.json`

Strict UTC microsecond RFC 3339: `YYYY-MM-DDTHH:MM:SS.ffffffZ` with exactly six
fractional digits, uppercase `T`/`Z`, and a valid proleptic Gregorian calendar
date. On success `expect` has `ok: true`, `epoch_seconds` (integer seconds
since `1970-01-01T00:00:00Z`, negative before 1970) and `micros` (fractional
microseconds `0..999999`). Invalid vectors have `expect: {"ok": false}`.
Python exercises the strict parser through the Hint v1 `created_at` validation
in `LiveSubscription.recv_hint`; TS exercises `parseRfc3339Micros`.

## `ws/frames.json`

- `auth_vectors`: exact compact 3-key JSON auth frame
  `{"type":"auth","credential":"...","conversation_id":"..."}` (fixed key
  order, no spaces). Python runner records the frame sent by
  `LiveSubscription.open` through a fake connection.
- `ready_vectors`: `frame_text` delivered as the first server frame during
  `LiveSubscription.open`; `expect.ok` is whether handshake reaches ready.
  Covers valid ready, hint-before-ready, extra key, duplicate key, non-object
  array/string, bad JSON, wrong type.
- `hint_vectors`: post-ready `recv_hint` frame texts. Valid frames require
  exactly the outer `{"type":"hint","hint":...}` keys and exactly the seven
  hint fields (`schema_version: 1`, lowercase UUID `event_id`, `event_type` in
  `message.created.v1`/`message.redacted.v1`, `app` matching
  `^[A-Za-z0-9._-]{1,128}$`, lowercase UUID `conversation_id` equal to the
  subscribed conversation, positive int64 `seq`, strict UTC microsecond
  `created_at`). `expect.ok: true` includes `event_type` and `seq`; all
  malformed/UUID-uppercase/mismatch/schema_version/boolean/float/zero-seq/
  bad-timestamp/duplicate-key/missing/extra/bad-app cases are rejected.

## `ws/close_codes.json`

Matrix of `(code, opened)` close classifications for `1000`, `1001`, `1002`,
`1006`, `1011`, `1012`, `4401`, `4403`, `4408`, `4409`, `4429`, `4503`.

- `expect_ts`: `4401` -> `"token_refresh"`; `4403`/`4408`/`1002` ->
  `"terminal"`; `1006` with `opened: false` -> `"opaque_probe"`; all other
  combinations (`1000`, `1001`, `1006 opened:true`, `1011`, `1012`, `4409`,
  `4429`, `4503`) -> `"retryable"`.
- `expect_python_retryable`: computed against
  `RoomSyncer._retryable(error, reconnect=True)` (`sdk/python/messaging.py:1495-1503`).
  Python runner constructs `WebSocketError("transport closed")` for
  `(1006, opened:false)` (retryable `true`) and `WebSocketClosed(code, ...)`
  for every other pair, which is retryable only for
  `4401`, `1012`, `4409`, `4429`, `4503`.

## `sync/*.json` traces

Each file has `{"traces": [...]}`:

```json
{
  "id": "...", "sdks": ["python", "ts"],
  "conversation_id": "<lowercase uuid>",
  "initial_cursor": 0,
  "page_limit": 50,
  "seed_messages": [],
  "tokens": ["token-a", "token-b"],
  "initial_history": [ /* server canonical Message objects at start */ ],
  "steps": [ { "op": "...", ... } ],
  "expect": { ... }
}
```

- `initial_history` is the server-side canonical room state at start;
  server `last_seq` starts at the maximum seq present (or `0`). Messages use
  the OpenAPI `Message` shape (normal or tombstone).
- `seed_messages` is the local `RoomSyncer` seed cache (`seedMessages`). Python
  shared traces always use `[]` because Python `RoomSyncer` has no seed
  parameter; cold-reload tail-probe traces are `["ts"]`.
- `tokens` is the credential sequence returned for successive WebSocket
  connection attempts in order; if exhausted, the last token repeats. HTTP
  requests are authenticated with the fixture client token and are not part of
  the token sequence.
- Fake HTTP history (`GET /v1/conversations/{id}/messages`): `limit` defaults
  to 50; `after` returns ascending `seq > after`; `before` returns the highest
  `limit` messages with `seq < before` in ascending order; neither returns the
  latest `limit` ascending. Response body is the
  `{ "messages": [...], "last_seq": server_last_seq }` envelope. Only `GET
  .../messages` history calls are counted in `http_history_calls`.

Supported step ops:

| `op` | fields | meaning |
| --- | --- | --- |
| `start` | — | Start `RoomSyncer` (first WS connection attempt + initial catch-up). |
| `ws_open` | — | Accept the pending WS handshake (101 upgrade, auth frame recorded). |
| `ws_ready` | — | Deliver `{"type":"ready"}` on the current connection. |
| `ws_hint` | `hint` (full 7-field Hint v1 object) | Deliver a hint frame on the active connection; wait until the syncer records it. |
| `ws_close` | `code`, `reason`, `opened` | Close the pending/active connection. `opened:false` means the handshake/transport never opened. |
| `server_add_message` | `message` | Upsert a Message into server canonical history. |
| `server_redact` | `seq`, `redacted_at` | Replace server message `seq` with a tombstone preserving `id`/`sender`/`created_at` and clearing text/options. |
| `server_set_http_error` | `status`, `code`, `once?` | Next history request(s) return `MessagingError(status, code)` (clear after one if `once:true`). |
| `server_clear_http_error` | — | Clear injected HTTP error. |
| `server_reset_last_seq` | `last_seq` | Override server `last_seq` (for cursor-ahead tests). |
| `sender_ack` | `message` | Call `RoomSyncer.record_sent_message(message)`. |
| `advance_ms` | `ms` | Advance the deterministic fake clock by `ms` and run due timers. |
| `settle` | — | Drive pending sync work to quiescence; if a retryable terminal close exists, start one reconnect (blocking connection attempts are resolved by subsequent `ws_open`/`ws_ready`/`ws_close` steps); a non-retryable terminal error is recorded. |
| `stop` | — | Close/stop the syncer. |

Runner determinism: Python uses zero `time.sleep` for synchronization; fake
WS/HTTP gates and `threading.Condition` barriers drive every step. `RoomSyncer`
is constructed with `backoff_base=0`, `backoff_max=0`, `empty_retry_delay=0`,
so its own internal retry `time.sleep(0)` returns immediately. `settle` uses
`RoomSyncer._wait_until` with a quiescence predicate (no real-clock waits).

`expect` fields:

- `cursor`: final `RoomSyncer.cursor`.
- `delivered_seqs`: ordered seqs passed to `onMessage`/`on_message`.
- `redacted_seqs`: ordered seqs passed to `onRedaction`/`on_redaction`.
- `message_texts` (optional): exact map `{"<seq>": "<text>" | null}` of the
  syncer's cached messages (null for tombstones); if omitted, not asserted.
- `terminal_error`: `null` or `{"type": ..., "code": ...}`. Canonical `type`
  values are SDK error class names: `WebSocketClosedError`,
  `MessagingError`, `AuthRejectedError`, `CursorAheadError`, `SyncGapError`.
  `code` is the numeric close code for `WebSocketClosedError`, the wire error
  string for `MessagingError`, `"auth_rejected"` for `AuthRejectedError`, and
  `"cursor_ahead"` for `CursorAheadError`.
- `degraded_reasons` (optional): ordered list emitted by TS `onDegraded`
  (`["ws_handshake"]` after six consecutive `opened:false` failures).
- `ws_connects_min` (optional): lower bound on WS connection attempts.
- `http_history_calls_max` (optional): upper bound on HTTP history calls.

Trace scenario coverage:

- `sync/basic_catchup.json`: multi-page initial catch-up; forward catch-up on
  hints including `seq == cursor + 1` and `seq > cursor + 1`; ignoring
  `message.created.v1` at `seq <= cursor`; duplicate `event_id` dedup.
- `sync/sender_ack_and_dedup.json`: sender ACK at `cursor + 1` advances
  immediately; sender ACK at `cursor + 2` buffers until `seq == cursor + 1`
  arrives from history and replaces the buffered ACK with the canonical copy
  (tombstone example).
- `sync/redaction_and_healing.json`: live `message.redacted.v1` at `seq <= cursor`
  refetches `after=seq-1&limit=1`, updates in place without cursor rewind and
  emits `onRedaction`; offline recall during a `4503` close heals on reconnect
  within the 35-second server-timestamp window while an older message outside
  the window is not refetched.
- `sync/cold_reload_and_cursor_ahead.json` (TS-only): cold reload with
  `initial_cursor > 0`, empty `seed_messages`, tail probe `before=cursor+1`
  heals tombstones within 35s of `tail[last].created_at`; and
  `CursorAheadError` when server `last_seq < cursor`.
- `sync/reconnect_and_auth.json`: shared `4403` terminal, HTTP
  `404 unavailable` terminal on reconnect, and `4401` token-refresh reconnect;
  TS-only opaque `1006 opened:false` HTTP probe catching `404 unavailable`,
  six opaque failures emitting `degraded_reasons: ["ws_handshake"]`, and three
  consecutive `4401` closes with distinct tokens and no ready halting with
  `AuthRejectedError`.
