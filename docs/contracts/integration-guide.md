# Generic messaging client integration guide

This guide is the host-application contract for the generic messaging engine's
TypeScript SDK (`@campusly/messaging-sdk`), zero-dependency Python
durable-consumer SDK, shared `/v1` compatibility fixtures, and production
deployment template. Sections 1–5 are generic and apply to any host
application; section 6 records the downstream F7.2b Core/H5 integration
contract and its locally verified status, and section 7 covers F8 durable
event consumption with the Python SDK.

The TypeScript SDK, shared-fixture and production-deployment baseline for
this guide is `7d9da05` (`7d9da05633f21ae63cb3a14615e85dc3127acc02`) on
branch `f7.2a/ts-sdk-readiness`. The wire contract remains
[protocol.md](protocol.md) and [api/openapi.yaml](../../api/openapi.yaml),
now at Schema v6 (`MinSupportedVersion = MaxSupportedVersion = 6`): F8 adds
durable member-scoped `agent` event consumption (`events:consume`, 11 new
`/v1/subscriptions*` operations for 31 `/v1` operations total, and 7-day
default event/delivery retention with fail-closed `410 cursor_expired`). The
design rationale is in [typescript-sdk.md](../decisions/typescript-sdk.md)
and [durable-consumers.md](../decisions/durable-consumers.md); runtime
behavior is taught in
[Chapter 8](../learning/08-typescript-sdk-and-client-boundaries.md).

## 1. Package installation and build/runtime boundary

### 1.1 Installing by SHA-pinned `npm` git dependency

Consume the SDK from a git repository URL pinned to a full 40-character commit
SHA. Pin the exact commit you verified; do not float a branch name.

```json
{
  "dependencies": {
    "@campusly/messaging-sdk": "git+https://git.example.com/org/campusly-messaging-engine.git#0123456789abcdef0123456789abcdef01234567"
  }
}
```

```sh
npm ci --ignore-scripts
```

`npm` has no `#subdirectory=` git dependency syntax, so the repository root
carries a minimal publish manifest at [package.json](../../package.json):

- `"name": "@campusly/messaging-sdk"`, `"version": "0.1.0"`, `"private": true`
  (blocks accidental registry publication while allowing git installs) and
  `"sideEffects": false`.
- No `"type"`, `"scripts"`, `"dependencies"` or `"devDependencies"` fields. A
  git dependency with a lifecycle script would force downstream installs to
  fetch devDependencies over the network and fail under `--ignore-scripts`.
- `"files": ["sdk/ts/dist/", "sdk/ts/README.md"]`, so `npm pack` ships only the
  compiled SDK, `sdk/ts/README.md`, and the repository root `README.md` that
  `npm` includes automatically, and excludes Go, Python, fixtures, tests and
  experiment trees.
- Dual `"exports"` for `"."` and `"./web"` (plus `"./package.json"`), each with
  `import` and `require` conditions and matching `.d.ts` declarations. The
  committed `sdk/ts/dist/esm/package.json` (`{"type":"module"}`) and
  `sdk/ts/dist/cjs/package.json` (`{"type":"commonjs"}`) markers keep ESM and
  CommonJS semantics unambiguous without setting a root `"type"`.

The compiled `sdk/ts/dist/` tree is committed so git installations never build
at install time. Its freshness is enforced by the non-mutating
[`scripts/check_ts_sdk.sh`](../../scripts/check_ts_sdk.sh) check: it compiles
into `.local/ts-dist-check/` and diffs against `sdk/ts/dist/`, so a source edit
without the matching committed output fails `make check`.

### 1.2 Compiler isolation and runtime boundary

- The compiler toolchain lives at
  [sdk/ts/tools/package.json](../../sdk/ts/tools/package.json) +
  [sdk/ts/tools/package-lock.json](../../sdk/ts/tools/package-lock.json) and
  contains exactly one package, `typescript@5.9.3` (zero transitive
  dependencies). [`scripts/build_ts_sdk.sh`](../../scripts/build_ts_sdk.sh)
  installs it only inside gitignored `.local/ts-tools/`, never in the repository
  root or `sdk/ts/`, keeping `node_modules/` out of `gofmt`/`go vet`/`go test`
  walks.
- [sdk/ts/tsconfig.base.json](../../sdk/ts/tsconfig.base.json) compiles with
  `target: "ES2019"`, `lib: ["ES2019"]`, `types: []`, `strict: true`,
  `exactOptionalPropertyTypes: true`, `noUncheckedIndexedAccess: true`,
  `verbatimModuleSyntax: true`, `isolatedModules: true`,
  `erasableSyntaxOnly: true`, `declaration: true`, and no source/declaration
  maps. Omitting `DOM`, `ES2020+` and `@types/node` turns accidental use of
  browser/Node globals, optional chaining, nullish coalescing or `.replaceAll`
  in shared core code into a compile error.
- The root `"."` entry is the zero-runtime-dependency pure-ES2019 core. It
  touches only `setTimeout`, `clearTimeout`, `Date.now` and `Math.random`,
  isolated in [`defaultClock`](../../sdk/ts/src/clock.ts). It never references
  `window`, `document`, `navigator`, `localStorage`, `sessionStorage`, `URL`,
  `URLSearchParams`, `TextEncoder`, `TextDecoder`, `atob`, `btoa`,
  `AbortController`, `structuredClone`, `globalThis`, `Buffer` or `process`.
- The `"./web"` entry ([`sdk/ts/src/web.ts`](../../sdk/ts/src/web.ts)) exports
  the standard browser/Node adapters: `createFetchHttpTransport`,
  `createBrowserWebSocketTransport`, `fromAbortSignal` and
  `createCryptoClientKey`. Hosts with restricted runtimes (such as `uni-app`
  Android `app-plus` V8) import only the root entry and supply adapters from
  section 2.
- Minimum supported Node version is 22 (`.node-version` records `22`); the SDK
  itself has no Node runtime dependency.

`make check` runs these guards through `check_ts_sdk.sh`: root manifest lint,
exact lockfile lint, compile-and-diff freshness, a banned-token scan over
`dist/{esm,cjs}` excluding `web.js`/`web.d.ts`, `SCHEMA_VERSION === 6` parity
against OpenAPI, a `node:vm` sandbox test that deletes DOM/Node globals and
`String.prototype.replaceAll`, the full unit and fixture test suites against
both ESM and CJS builds, and an `npm pack` consumer smoke test that checks
tarball contents and compiles a consumer with `tsc` under both
`moduleResolution: "bundler"` (with `verbatimModuleSyntax: true`) and
`moduleResolution: "node16"`.

### 1.3 Installing the Python durable-consumer SDK (`sdk/python/pyproject.toml`)

The F8 Python SDK remains zero-runtime-dependency and synchronous
(`sdk/python/messaging.py` uses only the standard library). A minimal
`pyproject.toml` at `sdk/python/pyproject.toml` lets downstream services
(`campusly-ai-engine`, `CAMS`) install it SHA-pinned with `pip`, with no
build step and no transitive dependencies:

```sh
pip install "git+https://<engine-git-host>/<org>/campusly-messaging-engine.git@<40-char-sha>#subdirectory=sdk/python"
```

Pin the exact 40-character commit SHA you verified; never float a branch
name. `messaging.py` still exposes `Client` for the HTTP operations and adds
the F8 subscription methods plus the `DurableConsumer` runner (see section 7).

## 2. Custom host adapters

All host I/O is injected through the minimal interfaces exported from the core
package ([`sdk/ts/src/transports.ts`](../../sdk/ts/src/transports.ts)). The core
never touches `fetch`, `WebSocket`, `AbortController`, `localStorage` or `uni`.

### 2.1 `HttpTransport`

```ts
interface HttpRequest {
  method: string;
  url: string;
  headers: Record<string, string>;
  body: string | null; // null => zero bytes AND no Content-Type header
  signal?: CancelSignal;
}
interface HttpResponse {
  status: number; // any HTTP status resolves; only transport failures reject
  headers: Record<string, string>; // lowercased keys
  body: string; // raw UTF-8 text, never pre-parsed
}
interface HttpTransport {
  request(req: HttpRequest): Promise<HttpResponse>;
}
```

Behavioral contract:

- `req.body === null` means **zero request bytes** and **no `Content-Type`
  header**. `MessagingClient` sends `null` on every GET and on all seven
  empty-body POSTs (`joinOpenGroup`, `leaveGroup`, `deleteGroup`,
  `redactMessage`, `revokeInvitation`, `acceptInvitation`,
  `declineInvitation`). The adapter must not inject a default JSON body or
  `Content-Type: application/json` when `body === null`.
- When `req.body` is a string, send those exact UTF-8 bytes and keep the
  client's `headers` (including `Authorization` and `Content-Type`).
- Resolve for every HTTP status; parse `res.body` as raw UTF-8 text and never
  pre-parse it. The client's strict JSON scanner requires raw text to enforce
  `int64` precision and duplicate-key rejection. Lowercase all response header
  names.
- Reject only on transport/timeout/cancellation failure, with
  `TransportError("network" | "timeout" | "cancelled")`. Do not reject on
  `4xx`/`5xx` statuses.
- Propagate `req.signal` cancellation to the underlying request when the host
  supports it. The core `createCancelSource()`/`CancelSignal` does not require
  `AbortController`.

### 2.2 `WebSocketTransport`

```ts
interface WsHandlers {
  onOpen(): void;
  onText(data: string): void;
  onNonText(): void;
  onClose(event: { code: number; reason: string; opened: boolean }): void;
}
interface WebSocketHandle {
  send(data: string): void;
  close(code?: number, reason?: string): void;
}
interface WebSocketTransport {
  connect(url: string, handlers: WsHandlers): WebSocketHandle;
}
```

Behavioral contract:

- Connect to the exact `url` argument. Never append query strings, send
  subprotocols, or add custom auth headers on the URL: after `onOpen` the SDK
  sends a strict three-key `auth` text frame
  `{"type":"auth","credential":"...","conversation_id":"..."}`.
- `onText` receives text frame payloads; route binary frames to `onNonText()`
  (which the SDK treats as a protocol violation). Never parse a hint into a
  message body.
- `onClose` must fire **at most once** with `{ code, reason, opened }`.
  `opened` is `false` when the upgrade/connection failed before `onOpen`.
  Missing, zero or unknown close codes map to `1006`; sanitize a missing reason
  to `""`. Because browsers, Node `WebSocket` and `uni.connectSocket` hide
  non-101 HTTP upgrade rejections behind `1006` with `opened: false`, the
  SDK's `RoomSyncer` turns that into one HTTP history probe before backoff.
- `send` and `close` must tolerate an already-closed socket without throwing
  into SDK state.

### 2.3 `CursorStore` and `Clock`

```ts
interface CursorStore {
  load(key: string): Promise<number | null>;
  save(key: string, seq: number): Promise<void>;
  remove(key: string): Promise<void>;
}
```

Keys are scoped as `msg:v1:<scope>:<conversation_id>` for multi-account
isolation. `MemoryCursorStore` and `WebStorageCursorStore(storage)` are built
in; `WebStorageCursorStore` accepts any synchronous string storage with
`getItem`/`setItem`/`removeItem` and never touches `localStorage`. An empty
stored string means `null`; corrupt or out-of-range values reject with
`ValidationError`, and `RoomSyncer` reports a non-terminal `onError`, fails
closed to cursor `0` rather than trusting the corrupt value, and resyncs from
`0`.

`Clock` (`monotonicMs`, `wallNowMs`, `setTimer`, `clearTimer`, `random`) is
injectable for deterministic tests. `TokenManager` and `RoomSyncer` use
`monotonicMs` for expiry, debounce and backoff scheduling.

### 2.4 Worked `uni-app` Vue 3 recipe (H5 + Android `app-plus` V8)

Shared code must obey the host's Android `app-plus` V8 guardrails: no `window`,
`document`, `navigator`, `localStorage`/`sessionStorage`, `new URL`,
`URLSearchParams`, `TextEncoder`/`TextDecoder`, `atob`/`btoa`, `AbortController`
or `.replaceAll`. Keep all `uni` calls at the application adapter boundary.

```ts
import {
  TransportError,
  WebStorageCursorStore,
  type HttpTransport,
  type WebSocketTransport,
} from "@campusly/messaging-sdk";

const uniHttp: HttpTransport = {
  request(req) {
    if (req.signal && req.signal.cancelled) {
      return Promise.reject(new TransportError("cancelled"));
    }
    return new Promise((resolve, reject) => {
      let settled = false;
      let cancelled = false;
      let unsubscribe: (() => void) | null = null;
      const cleanup = () => {
        if (unsubscribe !== null) {
          const fn = unsubscribe;
          unsubscribe = null;
          fn();
        }
      };
      const options: Record<string, unknown> = {
        url: req.url,
        method: req.method,
        header: req.headers,
        // Both are mandatory: uni.request otherwise parses JSON and loses int64 digits.
        dataType: "text",
        responseType: "text",
        timeout: 15000,
        success: (res) => {
          if (settled) return;
          settled = true;
          cleanup();
          if (cancelled || (req.signal && req.signal.cancelled)) {
            reject(new TransportError("cancelled"));
            return;
          }
          const headers: Record<string, string> = {};
          const rawHeaders = (res.header || {}) as Record<string, unknown>;
          for (const key of Object.keys(rawHeaders)) {
            headers[key.toLowerCase()] = String(rawHeaders[key]);
          }
          resolve({
            status: res.statusCode,
            headers,
            body:
              typeof res.data === "string"
                ? res.data
                : res.data === null || res.data === undefined
                  ? ""
                  : String(res.data),
          });
        },
        fail: (err) => {
          if (settled) return;
          settled = true;
          cleanup();
          reject(new TransportError(cancelled ? "cancelled" : "network", err));
        },
      };
      // Empty-body POSTs and GETs must omit `data` so zero bytes are sent.
      if (req.body !== null) {
        options.data = req.body;
      }
      const task = uni.request(options);
      if (req.signal) {
        unsubscribe = req.signal.onCancel(() => {
          cancelled = true;
          if (task && typeof task.abort === "function") task.abort();
          if (!settled) {
            settled = true;
            cleanup();
            reject(new TransportError("cancelled"));
          }
        });
      }
    });
  },
};

const uniWebSocket: WebSocketTransport = {
  connect(url, handlers) {
    let opened = false;
    let closed = false;
    let socketTask: UniApp.SocketTask | null = null;
    const finish = (code: number, reason: string) => {
      if (closed) return;
      closed = true;
      handlers.onClose({ code, reason, opened });
    };
    // `complete: () => {}` is required in Vue 3 on app-plus to receive the
    // SocketTask synchronously. Never pass `protocols`.
    socketTask = uni.connectSocket({
      url,
      complete: () => {},
      success: () => {},
      fail: () => finish(1006, ""),
    });
    if (socketTask) {
      socketTask.onOpen(() => {
        opened = true;
        handlers.onOpen();
      });
      socketTask.onMessage((event) => {
        if (typeof event.data === "string") handlers.onText(event.data);
        else handlers.onNonText();
      });
      socketTask.onError(() => {
        // Some app-plus builds omit onClose after a failed upgrade.
        finish(1006, "");
      });
      socketTask.onClose((event) => {
        const code =
          typeof event.code === "number" && event.code !== 0 ? event.code : 1006;
        finish(code, typeof event.reason === "string" ? event.reason : "");
      });
    }
    return {
      send(data) {
        if (socketTask) socketTask.send({ data });
      },
      close(code, reason) {
        if (socketTask && typeof socketTask.close === "function") {
          const closeOpts: Record<string, unknown> = {};
          if (code !== undefined) closeOpts.code = code;
          if (reason !== undefined) closeOpts.reason = reason;
          socketTask.close(closeOpts);
        }
      },
    };
  },
};

const cursorStore = new WebStorageCursorStore({
  getItem: (key) => {
    const value = uni.getStorageSync(key);
    // uni returns '' for an absent key; CursorStore treats '' as null.
    return value === "" || value === undefined || value === null ? null : String(value);
  },
  setItem: (key, value) => {
    uni.setStorageSync(key, value);
  },
  removeItem: (key) => {
    uni.removeStorageSync(key);
  },
});
```

Every guardrail is load-bearing:

- `dataType: "text"` and `responseType: "text"` preserve raw UTF-8 JSON text so
  the SDK's safe-integer scanner sees the original digits.
- Omitting `data` when `req.body === null` guarantees zero request bytes for
  GET and the seven empty-body POSTs.
- `complete: () => {}` returns the `SocketTask` synchronously on Vue 3
  `app-plus`; never pass `protocols`.
- Synthesizing `1006` when `onError` fires without `onClose` guarantees the
  at-most-once close contract; normalize missing/zero close codes to `1006`.
- `uni.getStorageSync` returning `''` for an absent key maps to `null`, not
  cursor `0`.
- **Origin:** native Android `app-plus` requests send no `Origin` header, which
  the engine's allowlists accept for non-browser clients. H5 Web requests are
  browser requests and send the page's exact origin, which must be listed in
  both `CORS_ALLOWED_ORIGINS` (HTTP) and `WS_ALLOWED_ORIGINS` (WebSocket) as a
  canonical `https://host[:port]` entry. Never embed a service provisioner
  secret or private signing key in H5.

Construct the session with these adapters through `MessagingSession` (or
`MessagingClient` + `RoomSyncer` + `ReadSeqSyncer` directly). See
[`sdk/ts/README.md`](../../sdk/ts/README.md) for the short form.

## 3. Credential issuance, renewal and Core-outage degraded continuity

### 3.1 Credential shape and trust boundary

Every HTTP and WebSocket call presents a compact JWS signed with Ed25519
(`alg: "EdDSA"`, `typ: "messaging+jwt"`, `kid` selecting the verifier public
key in the JWS header). The payload carries `iss`, single-element audience
`["campusly-messaging-v1"]`, `app`, `kind` (`human`, `agent` or `service`),
`sub` matching `^[A-Za-z0-9._-]{1,128}$`, `scope` (the engine's singular claim
name for exact ASCII space-separated scope words, sometimes abbreviated as
"scopes" in prose), `iat` and `exp`. The server requires `0 < exp - iat <= 600`
seconds (10-minute maximum TTL) and applies a bounded 5-second clock-skew
leeway (`exp + 5s` effective expiry) on both HTTP and WebSocket admission.

The SDK's `decodeUntrustedJwtClaims` enforces the header/payload shape and the
same 600-second lifetime bound **only** to schedule client renewal and reject
malformed provider output (`TokenShapeError`). It never verifies signatures and
never treats decoded claims as proof of authorization or identity; the engine
remains the only verifier and authorizer.

### 3.2 `TokenManager`: monotonic anchor, proactive renewal, degraded floor

`TokenManager` is configured with a provider returning either a token string
or `{ token, expiresIn }` (seconds, up to 600), plus optional `expectedSub`,
`expectedApp`, `expectedIssuer`, `onRefreshError` and a `Clock`. On each
provider call it captures `startedMonoMs = clock.monotonicMs()` **before**
invoking the provider, so device wall-clock jumps cannot shorten or extend the
token. It computes:

- `lifetimeMs` = `expiresIn * 1000` when provided, bounded by
  `(exp - iat) * 1000` from the token claims;
- `expiresAtMonoMs = startedMonoMs + lifetimeMs - skewSafetyMs` (default
  `skewSafetyMs = 2_000` ms);
- `refreshAtMonoMs = expiresAtMonoMs - min(90_000, lifetimeMs / 2)`, with
  optional `±jitterRatio` jitter (default `0`; e.g., `±10%` when
  `jitterRatio = 0.1`).

Decision table for `getToken` (default `minValidityMs = 5_000`; WebSocket
admission passes `30_000`):

| Time / state on monotonic clock | Behavior |
| --- | --- |
| `now < refreshAtMonoMs` | Return cached token immediately. |
| `refreshAtMonoMs <= now < expiresAtMonoMs - minValidityMs` | Return cached token immediately and start one single-flight background refresh; retry errors use equal-jitter backoff from `1s` up to `30s`, never failing the caller. |
| `now >= expiresAtMonoMs - minValidityMs` | Await the single-flight refresh; if the provider fails while `now < expiresAtMonoMs - 5_000` **and** the cached token is not rejected, still return the cached token and invoke `onRefreshError`. This preserves active messaging through a temporary Core/issuer outage until the 5-second expiry floor. |
| `now >= expiresAtMonoMs - 5_000` and refresh fails | Throw `TokenUnavailableError` (wrapped provider failure), or `TokenShapeError`/`StaleTokenError`/`DisposedError` unchanged where applicable. |

Concurrent callers join one `RefreshFlight`, so a burst of requests or sockets
opens at most one provider call. `providerTimeoutMs` (default `10_000`) bounds
a hung provider; cancelling one caller's `CancelSignal` aborts only that
waiter, not the shared refresh. `dispose()` is terminal: it clears timers,
cancels any in-flight provider call, rejects waiters with `DisposedError`, and
drops cached state. A caller-side `forceRefresh` with `reason: "rejected"`
never joins a flight started before the latest token invalidation generation;
it waits for that stale flight to settle and starts a fresh one.

### 3.3 `401 invalid_credential` single-refresh CAS dedup

The API verifies the credential in stateless middleware before any route
handler or SQL statement runs, so a parsed `401 {"error":"invalid_credential"}`
guarantees zero database mutation occurred. When a `TokenManager` is attached
to `MessagingClient`, a request that receives `401 invalid_credential`:

1. calls `tokens.invalidate(usedToken)`, which records the token in an 8-entry
   `rejectedRing`, clears the cache and bumps `rejectionEpoch` only when the
   token was the current cached token (CAS semantics), and bumps
   `invalidationGen` on current-token match or first-seen rejection (not on
   duplicate invalidations of the same already-rejected token);
2. calls `getToken({ forceRefresh: true, reason: "rejected", minValidityMs: 0 })`;
3. retries the **same request body (including mutations such as `sendMessage`)
   at most once** if the refreshed token string differs from the rejected one.

Concurrent requests that all received `401` with the same token call
`invalidate` redundantly; the generation increment happens once and the second
and third callers join the single new refresh flight, so the provider is called
once for the burst. If the provider returns the already-rejected token string,
`decodeProviderResult` throws `StaleTokenError` without sending a second HTTP
request. No other HTTP failure (network, timeout, `403`, `404`, `409`, `429`,
`5xx`, or a `401` with another error code) is ever auto-retried by
`MessagingClient`: callers own idempotency keys and explicit retry policy for
those cases.

WebSocket `4401` is routine expiry: the edge closes sockets at `exp + 5s` where
writable. `RoomSyncer` invalidates the expired token and reconnects immediately
when the provider yields a different token. If the provider returns the same
token, it fails with `WebSocketClosedError(4401, ..., { staleToken: true })`.
Three consecutive `4401` closes with three **distinct** tokens and no `ready`
frame in between trips the loop breaker and fails terminally with
`AuthRejectedError`, indicating a key mismatch or server clock skew rather than
a transient expiry. A `ready` frame resets the streak.

### 3.4 Zero-downtime public-key rotation

Public keys live in the JSON keyring mounted read-only at `/public.json` via
`PUBLIC_KEYS_FILE` (host file must be readable by container UID `65532`). The
private signing key stays with the issuer and is never deployed with the
engine. To rotate without invalidating live sessions:

1. Add the new public key alongside the old one in the keyring JSON, deploy it
   to every `api` and `edge` verifier, and restart them so the keyring reloads.
2. Switch the issuer to sign new credentials with the new `kid`.
3. Keep the old public key deployed until every credential signed with it has
   expired (at most 10 minutes plus the 5-second leeway), then remove it and
   restart the verifiers.
4. For emergency removal, remove the compromised key immediately and restart
   all verifiers; tokens signed by that key fail on the next request.

`TokenManager` refreshes proactively during rotation, so clients obtain the new
`kid` before the old key is retired.

### 3.5 Durable-consumer `agent` credentials (`events:consume`, Schema v6)

F8 adds the JWT scope `events:consume` for durable event consumption. In F8
this scope is strictly **`agent`-only**: every `/v1/subscriptions*` route
requires both `events:consume` and a verified `kind == "agent"` credential,
and `service` or `human` tokens always receive `403 scope_denied` even when
they carry the scope. No `principal` override or delegation is accepted in
request bodies; the subscription principal is derived solely from the verified
JWT (`agent:<sub>`). Cross-principal and cross-app subscription IDs return
uniform `404 unavailable`. Non-agent identities must not be granted
`events:consume` in the expectation that it works.

Core's `mint_agent_token` helper and agent token issuance are **not** part of
F8; they remain a separate follow-up (alongside deferred `F8b`/`F9` app-scoped
`service` intake and offline push-notification consumption, which reuse the
same Schema v6 tables and `scope_kind` column). When Core adds
`mint_agent_token`, it should mint short-lived (`<= 600s`) Ed25519
`messaging+jwt` tokens with `kind: "agent"`, a valid `sub`, and only the
scopes the consumer needs (`events:consume` plus `history` for canonical
history resync and any room actions such as `send` or `join` handled through
independently authorized APIs). Consumers use the zero-dependency Python
`DurableConsumer` runner or the subscription methods on `Client`.

## 4. Live synchronization and read-state lifecycle

### 4.1 `MessagingSession` and account isolation

`MessagingSession` bundles `{ tokens, client, createRoomSyncer,
createReadSeqSyncer, dispose }`. Cursor keys are scoped by `scope`/`cursorScope`
(`msg:v1:<scope>:<conversation_id>`), isolating two accounts on one device.
Switching accounts disposes the old session and constructs a new one. `dispose`
is terminal: it increments the session epoch, stops every `RoomSyncer`
immediately (no further callbacks), invokes `stop()` on every `ReadSeqSyncer`
and **awaits their bounded flush before disposing `TokenManager`**, so pending
read-state marks can still authenticate; optional `forgetCursors: true` then
removes tracked stored cursors. In-flight token waiters reject with
`DisposedError`.

### 4.2 `RoomSyncer`: one serialized pump, fencing, callbacks

`RoomSyncer` is a single-pump serialized actor. Dirty flags (`forwardDue`,
`maxHintSeq`, `healDue`, `redactionSeqs`, `senderAcks` capped at 256,
`seenEventIds` 256-entry FIFO ring) wake one pump loop. Each pass prioritizes:

1. an opaque WebSocket handshake HTTP probe (`opaqueProbePending`);
2. redaction healing (`healDue` / cold-reload heal and post-probe range heal);
3. contiguous forward catch-up (`GET .../messages?after=cursor`, applying only
   `seq === cursor + 1`, with sender ACKs superseding history);
4. queued `message.redacted.v1` refetches (`after=seq-1&limit=1`) for
   tombstones at or below the cursor.

Every socket connection increments a generation counter; events from stale
sockets are dropped. `stop()` increments the epoch, cancels the pump's lifetime
signal, closes the socket and guarantees no callbacks after it returns.

`onMessage` and `onRedaction` may be synchronous or return a promise. They run
**before** cursor advance or in-place tombstone mutation. A `delivering` frame
raises `ReentrancyError` for synchronous reentrant calls (except `stop()`) while
an awaited callback keeps the pump serialized without rejecting unrelated
`recordSentMessage()` enqueues. On callback rejection, cursor/state does not
advance, `onError` fires (non-terminal), and the pump retries after jittered
backoff. Durable cursors are saved after delivery and never rewound; a corrupt
stored cursor reports a non-terminal `onError`, fails closed to cursor `0`
rather than trusting the corrupt value, and resyncs from `0`.

`CursorAheadError` is terminal: if any history response returns
`last_seq < cursor` (for example after an environment reset), the syncer stops
instead of spinning into `SyncGapError` or skipping ahead. A history gap
(`seq !== cursor + 1`) or stalled empty page above `maxHintSeq` fails with
`SyncGapError`; `4403`/`4408`/`1002` are terminal close classifications; HTTP
`404 unavailable` and `403` are terminal.

### 4.3 Cold-reload redaction healing and opaque `1006` probing

When `RoomSyncer` starts cold with `cursor > 0`, no `seedMessages`, and an
`onRedaction` callback, the first `ready` runs `coldReloadHeal`:

- It probes `GET /messages?before=${coldHealCursor + 1}&limit=${pageLimit}`,
  takes the tail page's last message `created_at` as the 35-second anchor
  (server timestamp only), walks backward with `before=${first.seq}` while
  `created_at >= anchor - 35_000_000` microseconds, emits idempotent
  `onRedaction` for already-tombstoned rows, and seeds unredacted rows into the
  local cache.
- Messages delivered by the opaque HTTP probe or forward catch-up **above** the
  start cursor while the syncer was disconnected are not covered by the
  backward walk. After the cold heal completes, `postColdHealStart` records the
  start cursor and `refetchRecentRange` walks that forward range so a recall
  applied to a probe-delivered message is also healed.

Live `message.redacted.v1` hints are accepted at any `seq` (including
`seq <= cursor`): `RoomSyncer` fetches `after=seq-1&limit=1`, emits
`onRedaction` before mutating the cached entry in place, and never rewinds
`cursor`. Offline reconnects anchor the 35-second heal window at the oldest
known timestamp at socket loss, discard stale buffered sender ACKs, and refetch
recent cached unredacted messages.

Opaque close disambiguation: browsers, Node `WebSocket` and `uni.connectSocket`
hide non-101 upgrade rejections (`403`, `404`, `503`) behind `1006` with
`opened: false`. Every such close triggers one HTTP history probe before
entering WebSocket backoff. This keeps HTTP history available during edge
restarts and turns permanent `404 unavailable`/`403` rejections into immediate
terminal stops. After **6 consecutive** `opened: false` failures, the syncer
emits `onDegraded({ reason: "ws_handshake" })` once and keeps HTTP polling at
the backoff cap. Any socket that actually opens resets the opaque failure
counter.

### 4.4 `ReadSeqSyncer`

`ReadSeqSyncer` is a per-conversation monotonic read-state coalescer:

- `markRead(seq)` accepts a non-negative safe integer and advances a monotonic
  `desired` target; `noteServerReadSeq(seq)` folds in server-side self-send
  progress without queuing a redundant mark.
- A trailing debounce (`500ms`) coalesces bursts, bounded by `maxWaitMs`
  (`2000ms`), with at most one in-flight `POST /v1/conversations/{id}/read`.
- `flush()` forces the pending mark and returns `Promise<ReadState | null>`
  (`null` when nothing is pending or after a non-terminal retryable failure);
  `stop()` waits
  up to `2s` (`stopTimeoutMs`) for an in-flight request and attempts one bounded
  stop-time flush.
- Monotonic automatic retry with backoff is permitted **only** here and only
  for transport/timeout failures, `429` and `5xx`, backed by the monotonic
  `MarkRead` contract in [protocol.md](protocol.md). `400 invalid_request`
  rolls `desired` back to `acked` and reports a non-terminal `onError`;
  `404 unavailable` and `403` are terminal; other `4xx` roll back and report a
  non-terminal error without retrying.

## 5. Production deployment and origin/pool hardening

### 5.1 Bundle layout and checks

[`deployments/production/`](../../deployments/production/README.md) is a
generic single-host Compose template behind an operator-supplied
TLS-terminating reverse proxy:

- `compose.yaml`: PostgreSQL, Redis, one-shot `migrate`, and `api`, `worker`,
  `edge` using `MESSAGING_IMAGE`.
- `production.env.example`: required variables and production defaults using
  only generic `https://app.example.com` origins (no product-specific domains).
- `verify_production.py`: stdlib-only static and Compose-render checks (95
  checks at `7d9da05`), invoked by `make check`.
- `README.md`: proxy, pool, origin, Redis ACL, key rotation and Schema v5
  upgrade runbook.

### 5.2 Database pool sizing

The Go binary keeps conservative development defaults in
[`cmd/messaging/main.go`](../../cmd/messaging/main.go) (`16/4`, `4/2`, `12/4`,
`30m`, `5m`) and the `deployments/cluster/` benchmark topology is untouched.
Production and any real deployment should set `DB_MAX_IDLE_CONNS` equal to
`DB_MAX_OPEN_CONNS` per role to avoid connection churn (the F3.2 study observed
stock `MaxIdleConns=4` forcing 62–76 idle closes/s and backend re-forks):

| Role | `DB_MAX_OPEN_CONNS` | `DB_MAX_IDLE_CONNS` | `DB_CONN_MAX_LIFETIME` | `DB_CONN_MAX_IDLE_TIME` |
| --- | --- | --- | --- | --- |
| `api` | 16 | 16 | 30m | 15m |
| `worker` | 4 | 4 | 30m | 15m |
| `edge` | 12 | 12 | 30m | 15m |

Total default max open connections are `32`, leaving headroom below
PostgreSQL's default `100` limit; keep the sum at or below `70`. The binary
refuses to start if `DB_MAX_IDLE_CONNS > DB_MAX_OPEN_CONNS`, and both duration
values must be positive Go durations. If you lower a role's open connections,
lower its idle connections to the same value.

Root [`compose.yaml`](../../compose.yaml) carries role-prefixed empty-default
passthroughs directly on `api`, `worker` and `edge`:
`API_DB_MAX_OPEN_CONNS`, `API_DB_MAX_IDLE_CONNS`,
`API_DB_CONN_MAX_LIFETIME`, `API_DB_CONN_MAX_IDLE_TIME` (and `WORKER_DB_*`,
`EDGE_DB_*`; 12 references total). They are never placed in the shared
`*engine-env` anchor. Empty strings fall back to the Go binary defaults, so
development, `make up`, smoke and `make verify` behavior is unchanged.

### 5.3 Fail-closed configuration, Redis ACL and hardening

Every required production variable uses `${VAR:?...}` fail-closed
interpolation: `MESSAGING_IMAGE`, `APP_ID`, `TOKEN_ISSUER`,
`CORS_ALLOWED_ORIGINS`, `WS_ALLOWED_ORIGINS`, `DB_ADMIN_PASSWORD`,
`MESSAGING_PASSWORD`, `REDIS_PASSWORD`, `REDIS_EDGE_PASSWORD`,
`REDIS_MONITOR_PASSWORD` and `PUBLIC_KEYS_FILE`. Missing variables stop Compose
before any container starts.

- **Loopback binds:** only `api` (`127.0.0.1:8090`), `worker` (`127.0.0.1:8091`)
  and `edge` (`127.0.0.1:8092` WS, `127.0.0.1:8093` ops) publish host ports,
  all on loopback. `db` and `redis` publish no host ports. Keep worker/edge ops
  listeners private; unlike the API listener (`8090`), they do not enforce CORS
  origin rejection.
- **TLS reverse proxy:** terminate HTTPS at a same-host reverse proxy, proxy
  public API traffic to `127.0.0.1:8090`, and proxy `/v1/ws` to
  `127.0.0.1:8092` while preserving the HTTP/1.1 `Upgrade` and `Connection`
  headers. Do not rewrite the `Origin` header: the edge matches it byte-for-byte
  against `WS_ALLOWED_ORIGINS`.
- **Redis ACL:** Redis starts with `user default off` and exactly three
  least-privilege users derived from `APP_ID` (never test users):
  - `worker`: `PING` + `PUBLISH` on `messaging:v1:app:$APP_ID:conv:*`;
  - `edge`: `resetchannels`, `PING` + `SUBSCRIBE` + `UNSUBSCRIBE` on the same
    app-scoped pattern only;
  - `monitor`: `PING` + `INFO` + `PUBSUB` only.
  Each process receives only its own credential; rotating a credential or
  changing `APP_ID` is a coordinated Redis + process restart.
- **Container hardening:** `api`, `worker`, `edge`, `migrate` and `redis` run
  with `read_only: true`, `cap_drop: [ALL]`, `no-new-privileges:true`; Redis
  runs as `999:1000` with a small `/data` tmpfs and no persistence; `api` and
  `edge` mount `${PUBLIC_KEYS_FILE}:/public.json:ro`. `worker` has a 12-second
  stop grace and `edge` 15 seconds.

### 5.4 Exact-origin allowlists and live verification

`CORS_ALLOWED_ORIGINS` (HTTP API) and `WS_ALLOWED_ORIGINS` (WebSocket edge) are
comma-separated exact-match allowlists. Every entry must be a canonical
`https://host[:port]` origin:

- lowercase scheme and host, no path, trailing slash, query, fragment, userinfo
  or wildcard;
- omit default ports (`:443` for `https://`) because browsers omit them;
- never use `*`; multiple `Origin` headers, `null` and empty values are
  rejected;
- absent `Origin` remains allowed for non-browser SDKs (including native
  Android `app-plus`); on the HTTP API listener (`8090`) any present `Origin`
  on operations routes (`/healthz`, `/readyz`, `/metrics`) is rejected with
  `403 {"error":"forbidden"}` and no CORS headers;
- allowed origins receive the exact `Access-Control-Allow-Origin` plus
  `Vary: Origin` on success **and** error (`2xx`, `4xx`, `5xx`) responses, never
  `*` and never `Access-Control-Allow-Credentials`;
- preflight (`OPTIONS` with `Access-Control-Request-Method`) runs before auth
  and returns `204` for `GET`/`POST` with allowed headers
  `Authorization, Content-Type, Accept`, `Access-Control-Max-Age: 600`, and the
  exact preflight `Vary`.

The disposable live check (`TypeScriptSDKLiveIntegrationTest` running
[`sdk/ts/test/live_verify.mjs`](../../sdk/ts/test/live_verify.mjs) against a
dedicated CORS/WS-origin-configured `api`/`worker`/`edge`) exercises the real
SDK and the exact-origin boundary together: preflight, allowed `2xx`/`4xx`
headers, disallowed `403` and ops-route `403`, WebSocket upgrade `403` vs
`101`, provisioning/idempotency/invitations, live `message.created.v1` and
`message.redacted.v1`, `ReadSeqSyncer`, `401 invalid_credential` refresh and
`StaleTokenError`, terminal `4403` revocation, durable cursors and
`dispose({ forgetCursors: true })`, and hard `deleteGroup` followed by `404
unavailable`.

### 5.5 Schema v5 coordinated drain and rollout (superseded by Schema v6 in section 5.6)

`api`, `worker` and `edge` share an exact schema compatibility window
(`MinSupportedVersion = MaxSupportedVersion = 5`); mixed v4/v5 process sets
are rejected at startup and by `/readyz`. Upgrade procedure:

1. Stop accepting traffic at the reverse proxy and drain old `api`, `worker`
   and `edge` processes (12s worker / 15s edge Compose grace periods).
2. Take a verified PostgreSQL backup (`pg_dump`) or volume snapshot.
3. Run the one-shot `migrate` service to apply schema version 5; it runs under
   an advisory lock and rolls back atomically on failure.
4. Start the new `api`, `worker` and `edge` together on the same image, verify
   `/readyz`, then reopen the reverse proxy.

There are no destructive down migrations: fix forward after commit. Restoring
a pre-upgrade backup discards writes committed after the backup and can
resurrect deleted groups or recalled messages, so reconcile access and
tombstones before reopening traffic.

### 5.6 Schema v6 coordinated drain and rollout (F8)

F8 advances the shared exact schema compatibility window to Schema v6
(`MinSupportedVersion = MaxSupportedVersion = 6`); mixed v5/v6 process sets
are rejected at startup and by `/readyz`. Migration
`006_durable_consumers.sql` adds the durable-consumer tables and
`members.joined_seq` without modifying `001`–`005`. Upgrade procedure:

1. Stop accepting traffic at the reverse proxy and drain old `api`, `worker`
   and `edge` processes (12s worker / 15s edge Compose grace periods).
2. Take a verified PostgreSQL backup (`pg_dump`) before applying migration
   006.
3. Run the one-shot `migrate` service to apply schema version 6; it runs under
   an advisory lock and rolls back atomically on failure.
4. Start the new `api`, `worker` and `edge` together on the same image, verify
   `/readyz`, then reopen the reverse proxy.

Retention is configured with `EVENT_RETENTION_TTL` (default `168h`; `0`
disables automatic event sweep), `EVENT_RETENTION_SWEEP_INTERVAL` (default
`5m`), `EVENT_RETENTION_BATCH_SIZE` (default `1000`) and
`DELIVERY_RETENTION_TTL` (default `168h` from terminal state). The `messaging
worker` runs periodic sweeps and `messaging sweep` runs one on demand for
operators and tests. Sweeps never consult Redis hint publication and never
delete pending/leased deliveries; `messages` remains unbounded. Consumers
whose `scan_seq < trim_seq` fail closed with `410 cursor_expired` until they
resync canonical history through `GET /v1/conversations/{id}/messages` and
call `POST /v1/subscriptions/{sub_id}/reset`.

There are no destructive down migrations: fix forward after commit. Restoring
a pre-upgrade backup discards subsequent writes and rewinds durable stream
watermarks (`last_event_seq`, `trim_seq`, `ack_seq`), which can replay
already-processed `event_id`s; consumers must retain durable
`(subscription_id, event_id)` deduplication across backup restores.

## 6. Downstream F7.2b Core/H5 handoff contract and status

**Status (15 December 2026): implemented, locally verified, accepted, and
merged to `campusly-messaging` `main` at `681d21c` (tagged `f7.2b-verified`) —
verified revisions `campusly-messaging` `88e8a87`
(`88e8a87171c1c2528434bb38cf239a25a89387e7`), `CAMS` `7a61ced`
(`7a61ced5a3066c11e0b645a6148b5883dc76782a`), and `cams-h5` `cb83d0b`
(`cb83d0b1b80e278b845523f0c531fde94848d988`), with the SDK pinned to `3251f9a`
(`3251f9a98704974ab5641ca5c711c3425245246b`).**
`CAMS` (`f7.2b/messaging-adapter`) and `cams-h5`
(`f7.2b/messaging-sdk-integration`) remain on their verified task branches;
teach-back, Core/H5 base-branch merges, and any further remote action remain
separate and pending. The sole authorized remote push was the `.gitattributes`
`export-ignore` change on `campusly-messaging` `origin/main` at `3251f9a` (slim
GitHub archive, zero engine/SDK source delta above `f7.2a-verified` `e73070d`);
no other push, merge to Core/H5 base branches, PR, package publish, or
deployment was performed. Android `app-plus`
physical/emulator device execution is **deferred per owner direction** while
static guardrails pass (`4/4`, 0 allowlist changes) and H5 Web was verified live.
See [core-h5-integration.md](../decisions/core-h5-integration.md) for the frozen
design, [F7.2b evidence](../engineering/evidence/F7.2b.md) for SHA-pinned gate
outputs, pre-passing failures, and residual risks, [F7.2b.md](../handoff/F7.2b.md)
for the exit handoff, and [Chapter 9](../learning/09-core-h5-adapter-integration.md)
for the teaching pack.

F7.2a made **no edits** to `CAMS` or `cams-h5`. F7.2b was separately authorized
for Core/H5 write work after the F7.2a exit gate (owner acceptance, teach-back,
local merge and local annotated tag; no remote push or npm publish in F7.2a).
The downstream baselines below were verified read-only on 15 December 2026
before the isolated F7.2b branches were created; the actual implemented
credentials, routes, and verification outcomes are recorded in
[core-h5-integration.md](../decisions/core-h5-integration.md) and
[F7.2b evidence](../engineering/evidence/F7.2b.md).

### 6.1 Pinned downstream baselines

- **`CAMS` (`staging` at `89f46bf`):**
  - FastAPI + SQLModel/asyncpg + Alembic (single head `4d9ba5fe3c17`), router
    prefix `/api` (not `/api/v1`), error envelope `{"error", "message",
    "details?"}`.
  - `User.id` is a UUID4 string and is already a valid Messaging `sub`
    (`^[A-Za-z0-9._-]{1,128}$`).
  - `python-jose 3.5.0` is installed but lacks `EdDSA`; **`cryptography 46.0.3`
    is already installed** and exposes `Ed25519PrivateKey`. Mint
    `messaging+jwt` tokens directly with `cryptography` plus a stdlib compact
    JWS encoder (base64url header + payload + Ed25519 signature over
    `header.payload`); add no new dependency and no separate JOSE library.
  - Staging CORS origin is `https://staging.nuistcams.me`. Caddy at
    `api.nuistcams.icu` currently gates on the WeChat `MicroMessenger` user
    agent. No messaging tables or endpoints exist on `staging` today.
- **`cams-h5` (`feat/chat-assistant-ux` at `d8d393a`):**
  - Package manager is `npm` (`package-lock.json` v3, Node 22 CI `npm ci`,
    `.npmrc` npmmirror; local host Node `v24.14.1`, npm `11.11.0`). There is no
    pnpm/yarn.
  - uni-app Vue 3 + Vite 5.2.8 + TypeScript 5.9.3 with
    `moduleResolution: "bundler"`, `verbatimModuleSyntax: true`, `strict: true`,
    targeting both **H5 Web** and **Android `app-plus` V8 APK** (no
    Capacitor).
  - Android `app-plus` V8 guardrails
    (`src/app/resources/cross-platform-guardrails.test.mjs`): shared code must
    not use `window`, `document`, `navigator`, `localStorage`/`sessionStorage`,
    `new URL`, `URLSearchParams`, `TextEncoder`/`TextDecoder`, `atob`/`btoa`,
    `AbortController` or `.replaceAll`.
  - I/O must go through the section 2 adapters: `uni.request` with
    `dataType: "text"`, `responseType: "text"`, omitting `data` on empty-body
    POSTs; `uni.connectSocket` with `complete: () => {}` to obtain the
    synchronous `SocketTask`, never passing `protocols`, synthesizing `1006`
    if `onError` fires without `onClose`; `uni.getStorageSync`/`setStorageSync`/
    `removeStorageSync` with `'' -> null`. Native `app-plus` requests send no
    `Origin`; H5 Web sends its exact origin.
  - The unit harness runs `node --test` after transpiling TS to **CommonJS**
    and calling `require()` on bare specifiers, so the dual ESM/CJS package
    output is mandatory.
  - Existing chat module `src/modules/chat/` contains `ChatRepository`,
    `MockChatRepository` (18 demo users, 4 groups, 3 DMs, scripted AI
    assistant), a legacy `ApiChatRepository` stub (`markRead` and `subscribe`
    are no-ops; `toMessage` drops `seq`), and pages `inbox.vue`, `room.vue`,
    `group-info.vue`, `join.vue`, `create-group.vue`.

### 6.2 Package installation pattern for `cams-h5`

Pin `@campusly/messaging-sdk` to the exact 40-character commit SHA of the
verified F7.2a exit baseline in `package.json`:

```json
{
  "dependencies": {
    "@campusly/messaging-sdk": "git+https://<engine-git-host>/<org>/campusly-messaging-engine.git#<40-char-sha>"
  }
}
```

Install with `npm ci --ignore-scripts`. Commit the resolved lockfile entry
together with the SDK pin.

### 6.3 Principal kinds, token issuance and authority boundaries

- The generic TS SDK supports `human | agent | service`. F7.2b focuses on
  **`human` + `service`** principals; `agent` token issuance is deferred to F8.
- Core mints short-lived (`<= 600s`) Ed25519 `messaging+jwt` tokens for
  `human` callers bound to `User.id`, with only the scopes the UI needs for
  its actions (`join`, `send`, `history`, `leave`, `discover`,
  `invites:write`, `invites:read`, `members:read`). Never embed a service
  provisioner secret or private key in H5.
- Core mints app-scoped `service` tokens for server-to-server operations
  (provisioning, `members:write`, group deletion, directory/invite admin).
- **Group deletion boundary:** the generic engine and generic TS SDK expose
  `deleteGroup` (`POST /v1/conversations/{id}/delete`, scope
  `conversations:delete`). F7.2b Core/H5 withholds `conversations:delete` from
  `human` JWTs and reserves it for `service`/Core: H5 must call a Core API that
  coordinates domain cleanup and then calls the engine hard delete with a
  service token. No archive or soft-delete endpoint exists; a deleted keyed
  group's key is permanently retired.
- **Degraded continuity:** keep token TTL `<= 600s` with proactive client
  renewal (~90s lead). During a temporary Core issuer outage, clients continue
  using a cached token while it remains above the 5-second floor; H5 should
  refresh on foreground and on 401/4401 and dispose the old
  `MessagingSession` (with `forgetCursors` only when logging out) before
  constructing a new one on account switch. Coordinate issuer key rotation
  with `CAMS` and the deployed `PUBLIC_KEYS_FILE` keyring as in section 3.4.

### 6.4 Selective `cams-h5` swap rule

In `cams-h5`, swap **only where the messaging engine fits**: conversation
inbox/unread state, room history and live sync, send/reply/mention/metadata,
sender recall tombstones, read-state updates, invitations/join/create-group
admission, member listing and role display, and hard group deletion routed
through Core. Retain non-engine UI pieces (AI assistant, leader panel, voice
and any other non-engine affordances) on dummy data with explicit `TODO`
comments for future work, and keep the Android `app-plus` guardrails intact.
Do not automatically migrate abandoned historical chat branches.

### 6.5 F7.2b verification outcomes

F7.2b implemented and locally verified: `User.id` UUID4 subject mapping; the
three `uni` adapters and static Android `app-plus` guardrails (`4/4`, 0
allowlist changes, plus `uni-adapters.test.mjs`) in H5 Web; H5 renewal, cursor
and unread isolation including synchronous logout storage sweeps; real browser
exact-origin CORS preflight/allow/reject and WebSocket Origin upgrade checks
(no-Origin HTTP/WS allowance is tested on the engine/adapter side while Android
`app-plus` guardrails are verified statically and physical/emulator device
execution is deferred per owner direction);
`conversations:delete`, `provision`, and `members:write` withheld from `human`
tokens, with live `403 scope_denied` checks and Core-routed deletion closing a
live socket `4403`; and active messaging continuity through a temporarily
stopped Core issuer. At `88e8a87` / `7a61ced` / `cb83d0b`, `CAMS` pytest passed
42/42, `cams-h5` `npm test` passed 525/525 with clean type-check and H5 build,
and the live multi-Compose headless Chrome E2E passed 30/30; full evidence is
in [F7.2b evidence](../engineering/evidence/F7.2b.md) and the exit handoff is
[F7.2b.md](../handoff/F7.2b.md). Accepted on 15 December 2026, locally merged to
`campusly-messaging` `main` at `681d21c`, and tagged `f7.2b-verified`; Core/H5
base-branch merges, teach-back, and further remote actions remain separate and
pending.

## 7. Durable event consumption with the Python SDK (F8)

Schema v6 exposes five versioned durable event types:
`message.created.v1`, `message.redacted.v1`, `conversation.deleted.v1`,
`member.added.v1` and `member.removed.v1`. Consumers must ignore unknown
`event_type` values for forward compatibility. A member-scoped `agent`
subscription delivers only events for rooms where the agent is a current
member, respects `members.joined_seq` (strictly `seq > joined_seq` for content
events; no pre-join history or redaction metadata), enforces strict
per-conversation FIFO with at most one active lease per room, and hydrates
live messages on lease. A message redacted after capture is returned as the
standard tombstone without `text`, `reply_to_seq`, `mentions` or `metadata`.

The Python `DurableConsumer` runner wraps `POST /v1/subscriptions` plus
`lease`, `ack`, `nack`, `extend`, `quarantine`, `requeue` and `reset`:

- `on_batch` runs as a transactional callback; persist your effects together
  with `(subscription_id, event_id)` deduplication so redeliveries and backup
  restores are idempotent, then acknowledge the batch (the SDK provides an
  `event_id` deduplication helper).
- `token_provider` is a pluggable callback that returns a fresh `agent` JWT
  carrying `events:consume` (renew within the 10-minute maximum lifetime), so
  long runs recover from `401 invalid_credential` without embedding secrets.
- Use the optional background lease heartbeat/`extend` for slow handlers so
  long processing does not trigger visibility timeouts; otherwise a lease
  expires after its visibility window (`default_visibility_ms`, default 30s)
  and is retried with bounded backoff or quarantined after `max_attempts`
  (default 5).
- A `409 lease_lost` or per-item `lease_lost` means another worker reclaimed
  the lease; stop processing that delivery without re-applying effects.
- The SDK never auto-retries an uncertain `lease` call (which could have
  leased state server-side), surfaces `CursorExpiredError` (HTTP `410
  cursor_expired`) without silently resetting, and provides a graceful
  `stop()`.
- After a `CursorExpiredError`, resync canonical room state via
  `GET /v1/conversations/{id}/messages` and explicitly call `reset` with
  `head` or `join_floor`; `GET /v1/subscriptions/{sub_id}` exposes
  `trim_seq`, `scan_seq`, `ack_seq`, `created_head_seq`, `last_event_seq` and
  `cursor_expired`.
- A delivery with an unknown `event_type` is passed through or ignored
  according to runner configuration and can be acknowledged without crashing
  older consumers.

Ack, nack and extend remain allowed while the cursor is expired so in-flight
leases can be drained before `reset`.
