# Chapter 8 — Beneath The Browser: The TypeScript SDK, The Hostile Runtime, And Three Languages That Must Agree

> **Field guide, Chapter 8.** Prerequisite: [Chapter 4, the live edge and reconnect](04-live-transport-and-websocket-edge.md) and [Chapter 7, engine readiness and Schema v5](07-engine-readiness-and-schema-v5.md), with [Chapter 1, group lifecycle and revocation](01-group-lifecycle-and-revocation.md) as the authority background. This chapter reads the F7.2a implementation at verified checkout `7d9da05` (`7d9da05633f21ae63cb3a14615e85dc3127acc02`) on branch `f7.2a/ts-sdk-readiness`. Every source, fixture, script and config `file:line` citation matches `7d9da05`.
>
> **Status, stated honestly.** F7.2a is **IMPLEMENTED, TESTED, LOCALLY VERIFIED AT `7d9da05`, AND OWNER-ACCEPTED ON 15 DECEMBER 2026 — TEACH-BACK AND ANY REMOTE PUSH/PR/PUBLISH REMAIN SEPARATE AND PENDING.** Raw gate excerpts committed at `cdbc355` (`cdbc355494e145e4adfa1c6ec418dfac08f8d14d`) are [check-7d9da05.txt](../engineering/evidence/check-7d9da05.txt) and [integration-7d9da05.txt](../engineering/evidence/integration-7d9da05.txt), with bounded claims in [F7.2a evidence](../engineering/evidence/F7.2a.md) and the exit record in [F7.2a handoff](../handoff/F7.2a.md): `make check` and `make verify` (`95/95` real-PostgreSQL, real-Redis and real-edge integration tests in `312.185s`, 4 smoke checks, 107/107 Python SDK tests, 23/23 Python fixture tests, 95/95 production-config checks, TypeScript SDK 79/79 ESM and 79/79 CJS tests plus 279/279 fixtures in each, and 16/44/41/77 F3.1/F3.2 analysis and telemetry tests) exited `0`. The verified baseline was locally merged to `main` at `e73070d` and tagged `f7.2a-verified` (no remote push, no npm publish).
>
> **Companion documents.** [TypeScript SDK design decision](../decisions/typescript-sdk.md), [generic integration guide](../contracts/integration-guide.md), [messaging v1/v5 contract](../contracts/protocol.md), [F7.2a evidence](../engineering/evidence/F7.2a.md), [F7.2a handoff](../handoff/F7.2a.md), [living technical report](../reports/standalone-messaging.md), [roadmap](../engineering/roadmap.md).

## 1. The story: five ways a browser client breaks a server contract

Chapters 1–7 built a server that is careful about locks, ordering, revocation, and wire shapes. Chapter 7 ended with an HTTP contract that a browser could finally read (`Access-Control-Allow-Origin` on `409`, exact-origin allowlists, Schema v5). F7.2a crosses the boundary from the server into client runtimes the engineer does not control: a desktop Chrome tab, a Node test runner, and an Android WebView/V8 logic context that deletes most of the standard library. The same 279 shared fixture vectors must punish Go, Python, and JavaScript identically. The following five scenes are the failures that shaped the design. Each is a real trap in the code, not a hypothetical.

**`09:10:00` — "Works in Chrome" arrives on a phone without `window`.** `cams-h5` is a uni-app Vue 3 application that ships both H5 Web and an Android `app-plus` V8 APK. Shared code in `app-plus` may not rely on `window`, `document`, `navigator`, `localStorage`, `sessionStorage`, `new URL`, `URLSearchParams`, `TextEncoder`, `TextDecoder`, `atob`, `btoa`, `AbortController` or `.replaceAll`. A TypeScript SDK compiled with default DOM/ES2020 libs can use `fetch`, `WebSocket`, `AbortController` and `URLSearchParams` and still pass every browser test while throwing `ReferenceError` on the phone. Worse, the host consumes packages through `npm` (`package-lock.json` v3), which has no `#subdirectory=` syntax for monorepo git installs, and a git dependency with a `prepare` script forces downstream `npm ci` builds to fetch devDependencies over the network. F7.2a therefore splits the package at the root: a minimal [`package.json`](../../package.json#L1-L37) with `private: true`, no `type`/`scripts`/`dependencies`/`devDependencies`, a `files` allowlist of `sdk/ts/dist/` and `sdk/ts/README.md`, and dual `exports` for `"."` and `"./web"`; a pure-ES2019 `"."` core compiled with `lib: ["ES2019"]` and `types: []` ([tsconfig.base.json:1-19](../../sdk/ts/tsconfig.base.json#L1-L19)); committed ESM/CJS output with explicit module markers ([build_ts_sdk.sh:54-61](../../scripts/build_ts_sdk.sh#L54-L61)); and `./web` as the only place standard browser/Node adapters live ([web.ts:161-302](../../sdk/ts/src/web.ts#L161-L302)). The guardrail is mechanical, not a code-review convention: `check_ts_sdk.sh` compiles into `.local/ts-dist-check/` and diffs against committed `sdk/ts/dist/`, scans non-`web` dist for banned tokens and `?.`/`??`, runs a `node:vm` sandbox that deletes DOM/Node globals and `String.prototype.replaceAll`, runs the suite in both ESM and CJS, and packs the real repository root with `npm pack` before compiling a consumer under `bundler` and `node16` TypeScript resolution ([check_ts_sdk.sh:93-96](../../scripts/check_ts_sdk.sh#L93-L96), [check_ts_sdk.sh:380-447](../../scripts/check_ts_sdk.sh#L380-L447), [check_ts_sdk.sh:449-464](../../scripts/check_ts_sdk.sh#L449-L464), [check_ts_sdk.sh:466-520](../../scripts/check_ts_sdk.sh#L466-L520), [check_ts_sdk.sh:940-975](../../scripts/check_ts_sdk.sh#L940-L975), [sandbox.test.mjs:17-57](../../sdk/ts/test/sandbox.test.mjs#L17-L57)).

**`09:10:01` — "JSON is JSON" loses an integer and disagrees about whitespace.** JavaScript numbers are IEEE-754 doubles with an exact-integer ceiling of `2^53 - 1 = 9007199254740991`. The engine's `int64` fields (`seq`, `last_seq`, `read_seq`, `unread_count`, `reply_to_seq`) can exceed that. If a fixture loader calls `JSON.parse` on a response body before the SDK sees it, `9007199254740992` and `9007199254740993` collapse to the same double and a negative test passes for the wrong reason. All fixture payloads are therefore stored as raw strings (`body_text`, `frame_text`, `raw_json`) ([fixtures README:25-33](../../tests/fixtures/v1/README.md#L25-L33)), and the SDK's own strict scanner walks the digits, rejects duplicate object keys, rejects fractional or exponent tokens on integer fields, and throws `ProtocolError("unsafe_integer")` before `Number()` can round ([encoding.ts:312-325](../../sdk/ts/src/encoding.ts#L312-L325), [encoding.ts:462-529](../../sdk/ts/src/encoding.ts#L462-L529), [encoding.ts:569-619](../../sdk/ts/src/encoding.ts#L569-L619), [client.ts:93-113](../../sdk/ts/src/client.ts#L93-L113)). Cross-language drift does not stop at integers. Metadata keys must sort by UTF-8 bytes, so `"\uFFFF"` sorts before an astral character such as `😀`; a JavaScript `.sort()` on UTF-16 code units gets that comparison wrong. The hand-written canonicalizer reproduces `internal/storage/metadata.go` exactly — compact JSON, bytewise key order, C0 escapes, no HTML escaping, depth 6, 64 keys, 64-byte keys, 64-element arrays, 128 nodes, 4096 canonical UTF-8 bytes, integers bounded to `±(2^53 - 1)`, no NUL, no lone surrogates ([metadata.ts:4-10](../../sdk/ts/src/metadata.ts#L4-L10), [metadata.ts:679-694](../../sdk/ts/src/metadata.ts#L679-L694), [metadata.ts:696-777](../../sdk/ts/src/metadata.ts#L696-L777)). A one-byte UTF-8 counter counts a lone UTF-16 surrogate as 3 bytes, matching Go's `U+FFFD` replacement ([encoding.ts:5-41](../../sdk/ts/src/encoding.ts#L5-L41)). Message text blankness matches Go's `unicode.IsSpace`: U+0085 NEL is whitespace and rejected as blank, while U+FEFF BOM is not whitespace ([encoding.ts:43-85](../../sdk/ts/src/encoding.ts#L43-L85)). Timestamps use `days-from-civil` arithmetic with an explicit `epochUs: number | null` because year `0001` or `9999` overflows a double microsecond count even though `epochSeconds` and `micros` remain exact ([timestamp.ts:43-102](../../sdk/ts/src/timestamp.ts#L43-L102)). The shared corpus has 279 tagged entities; the Python runner executes the 204 shared ones and prints `executed=204 skipped_ts_only=75` with every skipped id, while the TypeScript runner executes `279` with `skipped=0` under both module formats ([test_sdk_fixtures.py:44-82](../../tests/test_sdk_fixtures.py#L44-L82), [test_sdk_fixtures.py:2052-2058](../../tests/test_sdk_fixtures.py#L2052-L2058), [fixtures.test.mjs:1183-1190](../../sdk/ts/test/fixtures.test.mjs#L1183-L1190)).

**`09:10:02` — A Core outage turns every socket and request into a renewal storm.** Tokens live at most 10 minutes (`exp - iat <= 600`) with a 5-second server leeway. If the phone's wall clock jumps forward an hour (or NTP corrects it backward), a naive SDK either refreshes in a permanent loop or thinks a dead token is still valid. `TokenManager` captures `startedMonoMs = clock.monotonicMs()` **before** calling the provider and anchors expiry on that monotonic time, not on the token's wall-clock claims ([token_manager.ts:405-428](../../sdk/ts/src/token_manager.ts#L405-L428), [token_manager.ts:325-395](../../sdk/ts/src/token_manager.ts#L325-L395)). It refreshes once proactively at `min(90_000, lifetimeMs / 2)` before the safety-adjusted expiry, coalesces concurrent callers into one `RefreshFlight`, and retries failed background refreshes with equal-jitter backoff from `1s` to `30s` ([token_manager.ts:175-212](../../sdk/ts/src/token_manager.ts#L175-L212), [token_manager.ts:287-323](../../sdk/ts/src/token_manager.ts#L287-L323), [token_manager.ts:652-755](../../sdk/ts/src/token_manager.ts#L652-L755)). Most importantly, when Core is unreachable and the cached token is approaching expiry, the manager still returns it while `now < expiresAtMonoMs - 5_000`, preserving active messaging through a temporary issuer outage right down to the 5-second floor ([token_manager.ts:757-789](../../sdk/ts/src/token_manager.ts#L757-L789)). When the API finally answers `401 {"error":"invalid_credential"}`, the middleware verifies the token before any handler or SQL runs, so zero database mutation occurred. `MessagingClient` calls `invalidate(usedToken)`, stores the rejected string in an 8-entry ring, asks for one forced refresh with `reason: "rejected"`, and retries the same request — including a mutation — at most once if the token string changed ([client.ts:558-601](../../sdk/ts/src/client.ts#L558-L601), [token_manager.ts:227-252](../../sdk/ts/src/token_manager.ts#L227-L252)). Three concurrent requests that all hit `401` with the same token call `invalidate` three times, but only the first bumps the invalidation generation; the other two join the one fresh flight instead of starting two more. If the provider hands back an already-rejected token, `decodeProviderResult` throws `StaleTokenError` without a second HTTP call ([token_manager.ts:355-357](../../sdk/ts/src/token_manager.ts#L355-L357)). No other HTTP status is retried implicitly, so `403`, `409`, `503` and ambiguous timeouts stay caller-owned.

**`09:10:03` — A callback rejects, a phone wakes up cold, and a browser hides `403` behind `1006`.** Three async traps meet in `RoomSyncer`. First, `onMessage` is user code: if it awaits a local database write and rejects, advancing the cursor before the callback resolves would silently skip that message forever. The pump invokes callbacks **before** mutating cursor or cache, keeps one serialized pump, guards synchronous reentrancy with `ReentrancyError`, and rolls back to retry after jittered backoff ([room_syncer.ts:1316-1347](../../sdk/ts/src/room_syncer.ts#L1316-L1347), [room_syncer.ts:1378-1405](../../sdk/ts/src/room_syncer.ts#L1378-L1405), [room_syncer.ts:1420-1474](../../sdk/ts/src/room_syncer.ts#L1420-L1474)). Second, a cold reload restores `cursor` from durable storage but has an empty message cache. A recall published while the app was closed created no `seq` gap, so nothing would trigger a fetch. On first `ready`, `coldReloadHeal` probes `before=cursor+1`, anchors on the tail page's last `created_at`, walks backward while messages are within 35 seconds, and emits idempotent `onRedaction` for tombstones ([room_syncer.ts:692-694](../../sdk/ts/src/room_syncer.ts#L692-L694), [room_syncer.ts:1987-2119](../../sdk/ts/src/room_syncer.ts#L1987-L2119)). There is a subtle extra hole: an opaque WebSocket failure can deliver a current message through the HTTP probe *above* the start cursor while the socket is down; if that message is then recalled before `ready`, the backward walk never visits it. `postColdHealStart` records the start cursor and re-fetches the forward range after the cold heal so probe-delivered messages above the start cursor are healed too ([room_syncer.ts:1776-1814](../../sdk/ts/src/room_syncer.ts#L1776-L1814)). Third, mobile and browser WebSockets cannot see why an upgrade failed: a non-101 `403`, `404` or `503` surfaces as close `1006` with `opened: false`. `RoomSyncer` treats that as `opaque_probe`, performs one HTTP history probe before backoff, converts permanent `404 unavailable`/`403` into terminal stops, and after six consecutive opaque failures emits `onDegraded({ reason: "ws_handshake" })` while continuing HTTP polling at the backoff cap ([room_syncer.ts:35-46](../../sdk/ts/src/room_syncer.ts#L35-L46), [room_syncer.ts:1049-1109](../../sdk/ts/src/room_syncer.ts#L1049-L1109), [room_syncer.ts:2121-2178](../../sdk/ts/src/room_syncer.ts#L2121-L2178)). Read-state has its own coalescer, `ReadSeqSyncer`, with trailing debounce and a `maxWait` bound; account disposal must flush pending marks **before** disposing `TokenManager` or the final read receipt loses its token ([read_seq_syncer.ts:242-325](../../sdk/ts/src/read_seq_syncer.ts#L242-L325), [session.ts:237-278](../../sdk/ts/src/session.ts#L237-L278)).

**`09:10:04` — Development pools work, production traffic melts PostgreSQL, and a browser cannot read the denial.** The Go binary keeps conservative development pool defaults (`16/4`, `4/2`, `12/4`) because `make up` and `make verify` must stay unchanged, and the F3.2 benchmark topology must stay preserved. In production, F3.2 already showed that `MaxIdleConns=4` against `MaxOpenConns=16` discards and re-dials connections 62–76 times per second, causing backend fork churn and queueing. The generic production bundle [`deployments/production/`](../../deployments/production/README.md) locks `DB_MAX_IDLE_CONNS == DB_MAX_OPEN_CONNS` for all three roles (`api 16/16`, `worker 4/4`, `edge 12/12`, total `32 <= 70`), adds fail-closed `:?` environment interpolation, loopback-only binds, read-only/cap-drop/no-new-privileges containers, a closed three-user Redis ACL derived from `APP_ID`, and canonical `https://` origin allowlists ([deployments/production/compose.yaml:1-139](../../deployments/production/compose.yaml#L1-L139), [deployments/production/README.md:55-118](../../deployments/production/README.md#L55-L118)). Root [`compose.yaml:78-81`](../../compose.yaml#L78-L81), [`98-101`](../../compose.yaml#L98-L101) and [`122-125`](../../compose.yaml#L122-L125) carry role-prefixed empty-default passthroughs on `api`/`worker`/`edge` only — never inside the shared environment anchor — so an empty string still falls back to the binary defaults. The boundary is verified live, not just statically: `TypeScriptSDKLiveIntegrationTest` starts a disposable CORS/WS-origin-configured `api`/`worker`/`edge` and runs `node sdk/ts/test/live_verify.mjs`, which checks exact-origin preflight, `2xx`/`4xx` CORS headers, disallowed/ops `403`, WebSocket `403` vs `101`, live SDK provisioning, hints, recall tombstones, read-state, `401` refresh, terminal `4403`, durable cursors and hard deletion ([integration.py:5423-5471](../../tests/integration.py#L5423-L5471), [live_verify.mjs:208-279](../../sdk/ts/test/live_verify.mjs#L208-L279), [live_verify.mjs:292-375](../../sdk/ts/test/live_verify.mjs#L292-L375), [live_verify.mjs:435-789](../../sdk/ts/test/live_verify.mjs#L435-L789)).

The naive choices and their costs:

| Naive choice | What fails | F7.2a boundary |
| --- | --- | --- |
| Default `tsc` libs (`DOM`, `ES2020+`, `@types/node`) | Core throws `ReferenceError` in Android `app-plus` V8 where `window`, `URL`, `TextEncoder`, `AbortController` and `.replaceAll` are absent | `lib: ["ES2019"]`, `types: []`, banned-token scan, `node:vm` stripped-global sandbox |
| `#subdirectory=` git dependency or `prepare` script | `npm` does not support subdirectory installs; lifecycle scripts force devDeps/network under `npm ci --ignore-scripts` | Root thin manifest with `files` allowlist and committed dual ESM/CJS `dist/` |
| `JSON.parse` on raw response/fixture bodies | `9007199254740992` and `9007199254740993` collide; duplicate keys silently overwrite | Strict duplicate-rejecting scanner on raw text; `Number.isSafeInteger` guards; raw `body_text` fixtures |
| JS default sort/`Date.parse`/`.trim()` | UTF-16 key order differs from UTF-8; year 0–99 remap and timestamp precision drift; U+0085 vs U+FEFF whitespace mismatch | Bytewise UTF-8 canonicalizer, hand-written proleptic-Gregorian parser with `epochUs: null`, Go `unicode.IsSpace` table |
| Wall-clock token expiry + one provider call per request | Clock jumps cause refresh loops or dead tokens; 401 burst storms the issuer | Monotonic anchor, single-flight proactive refresh, 5s degraded floor, CAS invalidate + 8-entry rejected ring, single HTTP retry |
| Callback after cursor advance; cold start trusts cursor only | Rejected callback loses a message; offline recall stays visible forever; probe-delivered message recall missed | Callback-before-advance actor, rollback+backoff, `coldReloadHeal` + `postColdHealStart` range heal |
| Treat close `1006` as generic retry | Edge restart hides `403`/`404`; permanent denial retries forever; dead handshake spins without history | Opaque `open:false` HTTP probe, terminal HTTP `404`/`403`, 6-strike `onDegraded({reason:"ws_handshake"})` polling |
| Same dev pool defaults in production; wildcard CORS | Connection churn and backend forks; wildcard/opaque errors; leaks on ops routes | Production `idle == open` `16/16`, `4/4`, `12/12`, fail-closed env, exact-origin CORS+WS, closed Redis ACL |

The chapter is organized as five acts plus diagrams, code tour, drills and Q&A:

| Act | Question | Boundary |
| --- | --- | --- |
| I | How does one package run in browsers, Node and stripped `app-plus` V8? | ES2019 core, `./web` isolation, root manifest, committed dual `dist/`, freshness/sandbox/pack checks |
| II | How do Go, Python and JavaScript agree on every byte? | Raw-text fixtures, strict safe-integer JSON, canonical metadata, Go whitespace, microsecond timestamps, 279 shared entities with gap report |
| III | How does auth survive renewal storms and Core outages? | Monotonic `TokenManager`, 90s single-flight renewal, 5s degraded floor, CAS `invalidate` + `StaleTokenError`, single 401 retry, 3x4401 breaker |
| IV | How does live sync survive async callbacks, cold reloads and opaque mobile closes? | Single-pump actor, generation fencing, cold heal + post-probe range heal, opaque HTTP probe, degraded polling, `ReadSeqSyncer`, dispose ordering |
| V | How do production pools, origins and the live stack stay bounded? | `deployments/production/` idle==open pools, fail-closed env, loopback/TLS proxy, closed Redis ACL, exact-origin CORS+WS, live `live_verify.mjs` |

**Invariant summary.**

- **I1 (Runtime boundary).** The root `"."` entry is pure ES2019 with zero runtime dependencies and no host globals outside `defaultClock`; only `"./web"` touches Fetch/WebSocket/AbortSignal/crypto; committed `dist/` matches `src/` under `check_ts_sdk.sh`.
- **I2 (Wire parity).** Every wire `int64` is validated as a safe integer before arithmetic; raw response/frame text is parsed by a strict duplicate-key-rejecting scanner; metadata canonical bytes, UTF-8 text bounds, Go whitespace rules and microsecond timestamps match the Go server and Python reference.
- **I3 (Gap honesty).** Every fixture entity has an explicit `sdks` tag; unknown tags fail; missing files fail; runners print executed and skipped ids; both SDKs enforce the OpenAPI 20-operation coverage gate.
- **I4 (Token continuity).** Expiry is anchored on the monotonic clock captured before provider invocation; one flight refreshes proactively at ~90s lead; degraded fallback returns a cached non-rejected token until the 5-second floor; `401 invalid_credential` changes token once through CAS invalidation and retries the request at most once.
- **I5 (Sync serialization).** One pump runs per `RoomSyncer`; stale socket generations are fenced; callbacks run before cursor/tombstone mutation; rejected callbacks roll back and retry with jitter; cursors save after delivery and never rewind.
- **I6 (Heal completeness).** Cold reload with `cursor > 0` walks backward from `before=cursor+1` within 35s of the server tail timestamp and then re-fetches the forward range above the start cursor; opaque `1006` probes HTTP before backoff; terminal errors stop instead of spinning.
- **I7 (Read-state lifecycle).** `ReadSeqSyncer` coalesces monotonically with trailing debounce and `maxWait`, retries only network/timeout/429/5xx, rolls back on 400, terminates on 403/404; session disposal flushes read marks before disposing tokens.
- **I8 (Operational boundary).** Production pools set `idle == open`, required secrets fail closed, binds are loopback-only behind TLS proxy, Redis ACL has exactly default/worker/edge/monitor users with app-scoped channels, and both HTTP CORS and WS origin checks are exact-match live-verified.

## 2. Act I — The package that had to fit in three runtimes

### 2.1 Root manifest choices are load-bearing

`npm` resolves a git dependency by cloning the repository and packing the root; it ignores `#subdirectory=`. The root [`package.json`](../../package.json#L1-L37) is deliberately tiny: `@campusly/messaging-sdk`, version `0.1.0`, `private: true`, `sideEffects: false`, `main`/`module`/`types`, dual `exports` with nested `import` and `require` conditions for `.` and `./web`, and `files` restricted to `sdk/ts/dist/` and `sdk/ts/README.md`. There is no `"type"` so other `.js` files in the repository keep their existing semantics, and no scripts or dependencies so `npm ci --ignore-scripts` never builds or fetches anything at install time. The compiled tree carries committed module markers: `sdk/ts/dist/esm/package.json` is `{"type":"module"}` and `sdk/ts/dist/cjs/package.json` is `{"type":"commonjs"}` ([build_ts_sdk.sh:54-61](../../scripts/build_ts_sdk.sh#L54-L61)). That makes `require()` from a CommonJS test harness resolve `.js` as CommonJS while Vite and `moduleResolution: "bundler"` see ESM — both from the same package without a root `"type"` conflict.

Compiler isolation protects Go tooling. `gofmt -l .`, `go vet ./...` and `go test -race ./...` walk every non-dot directory; a `node_modules/` tree in the repository root or `sdk/ts/` would enter those walks and might pull `.go` files. Therefore the only compiler dependency lives in [`sdk/ts/tools/package.json`](../../sdk/ts/tools/package.json) and [`sdk/ts/tools/package-lock.json`](../../sdk/ts/tools/package-lock.json) — exactly `typescript@5.9.3`, zero transitive dependencies — and [`build_ts_sdk.sh:29-47`](../../scripts/build_ts_sdk.sh#L29-L47) copies those manifests into gitignored `.local/ts-tools/` and runs `npm ci --prefix .local/ts-tools --ignore-scripts --no-audit --no-fund` only when the lock hash or binary is missing. `check_ts_sdk.sh` explicitly fails if any `node_modules` directory exists in the root, `sdk/ts/` or `sdk/ts/tools/` ([check_ts_sdk.sh:76-90](../../scripts/check_ts_sdk.sh#L76-L90)).

### 2.2 What "no DOM/Node globals" actually means

The core compiles with `target: "ES2019"`, `lib: ["ES2019"]`, `types: []`, `strict`, `exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`, `verbatimModuleSyntax`, `isolatedModules`, `erasableSyntaxOnly` ([tsconfig.base.json:1-19](../../sdk/ts/tsconfig.base.json#L1-L19)). That turns three entire categories of mistake into compile errors:

1. browser/Node globals (`window`, `fetch`, `WebSocket`, `AbortController`, `Buffer`, `process`, `TextEncoder`, `atob`, `localStorage`);
2. ES2020+ syntax such as optional chaining `?.` and nullish coalescing `??`, which the restricted V8 runtime may not parse;
3. declaration-heavy TypeScript constructs that cannot be erased cleanly.

The implementation avoids even the runtime helpers that survive ES2019 but disappear in restricted WebViews. `defaultClock` is the sole holder of host timing and randomness: `Date.now`, `setTimeout`, `clearTimeout`, `Math.random` ([clock.ts:82-109](../../sdk/ts/src/clock.ts#L82-L109)). Cancellation is a tiny listener list, not `AbortController` ([clock.ts:4-69](../../sdk/ts/src/clock.ts#L4-L69)). UTF-8 encoding/decoding and base64url are hand-written byte loops ([encoding.ts:105-301](../../sdk/ts/src/encoding.ts#L105-L301)). The web adapter declares the globals only inside `web.ts`, not in core, and `check_ts_sdk.sh` explicitly excludes `web.js`/`web.d.ts` from the banned-token scan while scanning every other file in `dist/esm` and `dist/cjs` ([check_ts_sdk.sh:380-391](../../scripts/check_ts_sdk.sh#L380-L391)). The scanner strips comments and string literals before matching so `window` inside a comment is not a false positive, but `window` in executable code always fails; it also scans for `?.` and `??` as literal substrings outside strings ([check_ts_sdk.sh:392-435](../../scripts/check_ts_sdk.sh#L392-L435)).

The `node:vm` sandbox is the proof that survives source-level tricks. It creates an empty VM context, deletes or undefines `window`, `document`, `navigator`, `localStorage`, `sessionStorage`, `URL`, `URLSearchParams`, `TextEncoder`, `TextDecoder`, `atob`, `btoa`, `AbortController`, `structuredClone`, `Buffer`, `process`, `fetch`, `WebSocket`, `setTimeout` and `clearTimeout`, deletes `String.prototype.replaceAll`, asserts they are all undefined, then loads the compiled CommonJS core files through a tiny relative-only loader and exercises primitives, `TokenManager`, and client/sync behavior ([sandbox.test.mjs:17-87](../../sdk/ts/test/sandbox.test.mjs#L17-L87)). At `7d9da05` that test passed `1/1` in `112.97ms` on the recorded check run; the real suite is `79` tests against ESM and `79` against CJS.

### 2.3 Packaging checks that cannot be fooled by a stale `dist/`

`check_ts_sdk.sh` is non-mutating with respect to tracked files: it builds to `.local/ts-dist-check/` and runs `diff -ru .local/ts-dist-check sdk/ts/dist` ([check_ts_sdk.sh:93-96](../../scripts/check_ts_sdk.sh#L93-L96)). If a contributor edits `sdk/ts/src/` and forgets to commit the rebuilt `dist/`, `make check` fails with a diff. The pack smoke test runs `npm pack` directly from the real repository root into `.local/ts-pack-smoke/` and asserts the tarball contains only `package/package.json`, `package/README.md`, `package/sdk/ts/README.md`, and files under `package/sdk/ts/dist/`, with required ESM/CJS entries present and no `src/`, `test/`, or `live_verify.mjs` ([check_ts_sdk.sh:466-520](../../scripts/check_ts_sdk.sh#L466-L520)). It then unpacks the tarball as an installed `node_modules/@campusly/messaging-sdk`, executes both `import` and `require()` smoke checks, and runs the local `tsc` against a consumer tsconfig using `moduleResolution: "bundler"` + `verbatimModuleSyntax: true` and another using `moduleResolution: "Node16"` with `.mts` and `.cts` files ([check_ts_sdk.sh:522-975](../../scripts/check_ts_sdk.sh#L522-L975)). The recorded check output ends `esm consumer smoke ok`, `cjs consumer smoke ok`, `check_ts_sdk.sh: all TypeScript SDK checks passed`.

## 3. Act II — Three languages, one byte-level contract

### 3.1 The shared fixture corpus

The fixture corpus lives under [`tests/fixtures/v1/`](../../tests/fixtures/v1/README.md). [`manifest.json`](../../tests/fixtures/v1/manifest.json#L1-L42) pins `format: 1`, `schema_version: 5`, the exact 20 OpenAPI `/v1` operation ids, and the 14 fixture JSON files. Both runners parse `api/openapi.yaml` with their standard library only and assert the manifest operation set equals the 20 `/v1` `operationId`s and that every operation has at least one vector ([test_sdk_fixtures.py:219-295](../../tests/test_sdk_fixtures.py#L219-L295), [test_sdk_fixtures.py:741-753](../../tests/test_sdk_fixtures.py#L741-L753), [fixtures.test.mjs:805-824](../../sdk/ts/test/fixtures.test.mjs#L805-L824)). The 279 entities are spread across:

- `http/operations.json`: all 20 operations plus the list-returning `getHistoryMessages` variant, path percent-encoding (`/`, `%`, space, `?`, `#`), empty-body zero-byte assertions for all 7 empty-body POSTs, optional-field omission vs explicit `""`/`0` pass-through, both `HistoryResponse` and list history semantics.
- `http/errors.json`: all 15 error codes, unknown-code pass-through, non-JSON `502` fallback to `http_error`, empty body, missing `"error"`, and TS-only non-string `"error"` normalization.
- `http/auth_retry.json` (TS-only): `401 invalid_credential` single refresh on GET and on `sendMessage` mutation, 401 twice stops, concurrent 401 CAS dedup, stale-token no retry, `403` no retry, `503` no retry.
- `json/integers.json`: raw payloads for message/history/read_state/inbox/hint contexts at `0`, `1`, `2^53 - 1`, `2^53`, `2^53 + 1`, `2^63 - 1`, `2^63`, `-1`, `1.0`, `"1"` and `true` with explicit `expect_python` and `expect_ts`.
- `json/metadata.json` and `json/text.json` (TS-only): canonical metadata byte lengths, UTF-8 byte counting including lone surrogates, Go `unicode.IsSpace` blankness, astral text and byte bounds.
- `json/timestamps.json`: strict UTC microsecond RFC 3339 (years `0001`, `0099`, `2026`, `9999`, leap day, invalid calendar dates, non-`Z` offsets, wrong fractional digits).
- `ws/frames.json` and `ws/close_codes.json`: exact three-key compact auth frame, ready frame strictness (hint-before-ready, extra key, duplicate key), strict seven-field Hint v1 for both event types (uppercase UUID, schema version 2, boolean/float/zero seq rejected), and the full `(code, opened)` classification matrix.
- `sync/*.json`: deterministic fake-clock traces for catch-up, sender ACK/dedup, redaction and reconnect healing, cold reload/cursor-ahead (TS-only) and reconnect/auth including opaque `1006` and three-distinct-token `4401` (TS-only).

Every vector/trace/frame carries `"sdks"`; unknown tags fail hard in both runners ([tests/fixtures/v1/README.md:35-69](../../tests/fixtures/v1/README.md#L35-L69)). The Python runner uses the real, unmodified `sdk/python/messaging.py` against fake HTTP/WS transports with barrier synchronization (zero `time.sleep` for synchronization) and prints its gap report in `tearDownModule`: `[python fixtures] executed=204 skipped_ts_only=75 ids=[...]`, then asserts that the executed set equals the expected Python-tagged set with no missing or extra ids ([test_sdk_fixtures.py:174-185](../../tests/test_sdk_fixtures.py#L174-L185), [test_sdk_fixtures.py:2044-2058](../../tests/test_sdk_fixtures.py#L2044-L2058)). The TS runner fails closed when `manifest.json` is absent, validates every file is listed and every listed file exists, prepares each entity through `prepareVector` (skipping only entities not tagged `ts`), prints `TS fixture summary (esm|cjs): executed=279 skipped=0`, and asserts at least one execution and zero unknown tags ([fixtures.test.mjs:59-100](../../sdk/ts/test/fixtures.test.mjs#L59-L100), [fixtures.test.mjs:805-884](../../sdk/ts/test/fixtures.test.mjs#L805-L884), [fixtures.test.mjs:1183-1190](../../sdk/ts/test/fixtures.test.mjs#L1183-L1190)).

### 3.2 Safe integers and strict JSON parsing

JavaScript cannot represent all `int64` values exactly. The SDK's response validator checks `typeof value === "number"`, `Number.isFinite`, `Number.isSafeInteger` and minimum bounds on every `seq`, `last_seq`, `read_seq`, `unread_count` and `reply_to_seq` field, throwing `ProtocolError("unsafe_integer")` when the value exceeds `±(2^53 - 1)` instead of guessing ([client.ts:93-138](../../sdk/ts/src/client.ts#L93-L138)). The strict JSON parser goes further: before `Number(token)` is called it counts normalized digits against `"9007199254740991"`, rejects fractional/exponent tokens outright (`1.0` is not accepted on an integer field), rejects leading zeros, rejects duplicate object keys by checking `hasOwnProperty` before defining the property with `Object.defineProperty` (so `__proto__` cannot poison the object), rejects lone surrogates in JSON strings, and rejects trailing content after the value ([encoding.ts:312-325](../../sdk/ts/src/encoding.ts#L312-L325), [encoding.ts:462-529](../../sdk/ts/src/encoding.ts#L462-L529), [encoding.ts:569-619](../../sdk/ts/src/encoding.ts#L569-L619), [encoding.ts:656-679](../../sdk/ts/src/encoding.ts#L656-L679)). The fixture runner assumes only that fixture files themselves are valid JSON while wire payloads are strings; that is why a `seq` of `9007199254740993` reaches the parser as exact digits.

### 3.3 Canonical metadata, text bounds and timestamps

Metadata must retry identically after reordered keys or `\u003c` escaping, and must match Go's canonical bytes exactly. The JS validator enforces the same constants as `internal/storage/metadata.go` ([metadata.ts:4-10](../../sdk/ts/src/metadata.ts#L4-L10)): depth `<= 6`, `<= 64` keys, key bytes `1..64`, array length `<= 64`, `<= 128` total nodes, canonical bytes `<= 4096`, integers `±9007199254740991` only. It validates raw JSON separately because `JSON.parse` silently accepts `\u0000` and repairs lone surrogate escapes ([metadata.ts:696-777](../../sdk/ts/src/metadata.ts#L696-L777)). The canonical renderer emits compact JSON with keys sorted by UTF-8 bytes — not JS UTF-16 order — escapes only quotes, backslashes and C0 controls (no HTML escaping), emits raw UTF-8 for non-ASCII and astral code points, and canonicalizes `-0` to `0` ([metadata.ts:622-677](../../sdk/ts/src/metadata.ts#L622-L677)). The quoted fixture tests (`metadata_utf8_byte_key_sort`, `metadata_astral_surrogate_pair`, etc.) exist precisely because these are easy to get subtly wrong.

Text validation reproduces Go's `strings.TrimSpace` blank rejection: `isGoUnicodeSpace` lists exactly the Go `unicode.IsSpace` code points — including `0x85` NEL and `0xFEFF` excluded — so a message consisting solely of `\u0085` is rejected as blank while one containing `\uFEFF` is not ([encoding.ts:43-85](../../sdk/ts/src/encoding.ts#L43-L85)). `utf8ByteLength` counts a valid surrogate pair as 4 bytes, a lone surrogate as 3 bytes (matching Go's `U+FFFD` replacement on UTF-8 encoding), and accepts `1..8192` bytes with no NUL ([encoding.ts:5-41](../../sdk/ts/src/encoding.ts#L5-L41)). `parseRfc3339Micros` validates exact length 27, uppercase `T`/`Z`, six fractional digits, real calendar dates via `daysInMonth`/`daysFromCivil`, year `1..9999`, and computes `epochUs` only when it remains a safe integer; for extreme years `epochUs` is deliberately `null` while `epochSeconds` and `micros` stay exact for comparisons ([timestamp.ts:53-102](../../sdk/ts/src/timestamp.ts#L53-L102), [timestamp.ts:104-139](../../sdk/ts/src/timestamp.ts#L104-L139)).

**Invariant I2.** Every wire integer is checked as a safe integer before arithmetic; raw response/frame text is parsed without duplicate keys or precision loss; metadata canonicalization, UTF-8 byte counting, Go whitespace and strict microsecond timestamps match the server and Python reference; all 279 shared entities are executed by the TypeScript SDK and the Python skip list is explicit, never silent.

## 4. Act III — Renewal storms, Core outages and the 401 burst

### 4.1 Why the provider call is wrapped in monotonic time

A token has wall-clock claims `iat`/`exp` set by the issuer, but the phone's wall clock may be wrong. If the SDK schedules refresh at `exp - now()`, a backward clock jump makes it think a valid token is expired repeatedly, and a forward jump makes it wait too long. `TokenManager` captures `startedMonoMs = clock.monotonicMs()` immediately before invoking the provider ([token_manager.ts:405-428](../../sdk/ts/src/token_manager.ts#L405-L428)). It decodes the returned JWT only for shape and scheduling (`EdDSA`, `messaging+jwt`, safe integer `iat`/`exp`, `0 < exp - iat <= 600`, optional `sub`/`app`/`iss` expectations) and rejects malformed provider output as `TokenShapeError` ([jwt.ts:62-161](../../sdk/ts/src/jwt.ts#L62-L161), [token_manager.ts:325-395](../../sdk/ts/src/token_manager.ts#L325-L395)). Expiry is anchored at `startedMonoMs + lifetimeMs - skewSafetyMs` (default 2s safety) and refresh at `expiresAtMonoMs - min(90_000, lifetimeMs / 2)` with optional `±jitterRatio` jitter (default `0`; e.g., `±10%` when `jitterRatio = 0.1`). The network latency of the provider call cannot move the anchor toward expiry, and a wall-clock jump during the call changes nothing.

### 4.2 Single-flight proactive refresh and degraded continuity

A busy page can have dozens of concurrent HTTP requests and multiple room sockets. If each `getToken()` call triggered its own provider fetch when the token was near refresh, the client would stampede Core. Instead `startRefresh` returns the existing `RefreshFlight` if one is active, and `backgroundRefresh` starts at most one proactive flight when `now >= refreshAtMonoMs` ([token_manager.ts:314-323](../../sdk/ts/src/token_manager.ts#L314-L323), [token_manager.ts:480-512](../../sdk/ts/src/token_manager.ts#L480-L512), [token_manager.ts:693-755](../../sdk/ts/src/token_manager.ts#L693-L755)). If the provider fails:

- `onRefreshError` is invoked, but observer exceptions are swallowed so state is not corrupted.
- Degradable failures schedule an equal-jitter retry cap from `backgroundRetryMinMs = 1000` doubling to `backgroundRetryMaxMs = 30000`; `nextRetryMonoMs` blocks repeated requests from hammering the provider during the outage.
- The request path calls `awaitFlightWithFallback`: if the provider failed while `now < fallback.expiresAtMonoMs - 5000` and the fallback is not rejected, it returns the cached token anyway ([token_manager.ts:514-546](../../sdk/ts/src/token_manager.ts#L514-L546), [token_manager.ts:757-789](../../sdk/ts/src/token_manager.ts#L757-L789)). That 5-second floor is the contract: a Core outage shorter than the remaining token lifetime does not break active HTTP requests or WebSocket reconnects, but a truly expired token is never sent. `TokenShapeError`, `StaleTokenError` and `DisposedError` are non-degradable and surface immediately.

WebSocket admission requests `minValidityMs: 30000` so a socket does not authenticate with a token about to expire on the edge's `exp + 5s` schedule, yet it still falls back to a cached token with more than 5 seconds remaining if Core is down ([room_syncer.ts:714-739](../../sdk/ts/src/room_syncer.ts#L714-L739)).

### 4.3 The 401 CAS path and why mutations may retry once

The Go HTTP API verifies bearer tokens in stateless middleware before dispatch; a `401 {"error":"invalid_credential"}` means no handler ran and no SQL mutation occurred. That lets the client safely retry the *same* request once, including a mutation, because the request is known to have had no effect. The client checks the exact error code, requires a `TokenManager` (a bare provider function does not get automatic retry), calls `invalidate(firstToken)`, and asks for `forceRefresh: true, reason: "rejected"` ([client.ts:558-601](../../sdk/ts/src/client.ts#L558-L601)). `invalidate` records the token in an 8-entry `rejectedRing`, clears the cache and bumps `rejectionEpoch` only when the token is the current one, and bumps `invalidationGen` on current-token match or first-seen rejection (ignoring duplicate invalidations of an already-rejected token) ([token_manager.ts:227-252](../../sdk/ts/src/token_manager.ts#L227-L252)). The generation matters during concurrency:

1. Suppose requests A, B, C all hold token `T1` and all get `401`. A calls `invalidate(T1)`: `T1` is current, so generation increments to `G+1` and cache clears. B and C call `invalidate(T1)`: `T1` is already rejected and no longer current, so they do not increment again.
2. All three call `getToken(forceRefresh, reason: "rejected")`. A starts the refresh flight marked with `invalidationGenAtStart = G+1`. B and C see an in-flight flight whose start generation is not older than current (`existing.invalidationGenAtStart < this.invalidationGen` is false), so they join it rather than spawning duplicates ([token_manager.ts:652-691](../../sdk/ts/src/token_manager.ts#L652-L691)).
3. If a refresh was already in flight *before* the invalidation (`invalidationGenAtStart < G+1`), `executeForceRefresh` refuses to reuse it: it waits for that stale flight to settle and starts a new refresh with reason `"rejected"`, preventing a pre-invalidation token from being handed back to the 401 caller.
4. If the provider returns the exact rejected token string, `decodeProviderResult` sees `isRejected(token)` and throws `StaleTokenError`; the client sees `refreshed === firstToken` and does not send the second HTTP request ([token_manager.ts:355-357](../../sdk/ts/src/token_manager.ts#L355-L357), [client.ts:590-593](../../sdk/ts/src/client.ts#L590-L593)).

The 8-entry ring is bounded so repeated bad tokens cannot grow memory, yet large enough to recognize a provider returning one of a few expired strings. A `forceRefresh` with reason `"rejected"` also returns early if a rejected refresh for the same rejection epoch already succeeded, avoiding a second refresh loop ([token_manager.ts:710-717](../../sdk/ts/src/token_manager.ts#L710-L717)).

### 4.4 WebSocket `4401`: routine expiry vs key mismatch

The edge closes a live socket with `4401 ("authentication failed")` at `exp + 5s` where writable. `RoomSyncer` classifies `4401` as `token_refresh` ([room_syncer.ts:35-46](../../sdk/ts/src/room_syncer.ts#L35-L46)). On close it records the used token in `consecutiveAuthTokens`; if that list reaches 3 **distinct** tokens with no `ready` between them, it fails terminally with `AuthRejectedError` ([room_syncer.ts:1068-1094](../../sdk/ts/src/room_syncer.ts#L1068-L1094)). Otherwise it invalidates the expired token (when a `TokenManager` is present) and reconnects immediately with reason `auth_retry`; `fetchConnectToken` throws `StaleTokenError`, which becomes terminal `WebSocketClosedError(4401, ..., { staleToken: true })` if the provider repeats the same token ([room_syncer.ts:714-739](../../sdk/ts/src/room_syncer.ts#L714-L739), [room_syncer.ts:741-770](../../sdk/ts/src/room_syncer.ts#L741-L770)). Any `ready` frame resets `consecutiveAuthTokens` and the reconnect attempt counter ([room_syncer.ts:979-1003](../../sdk/ts/src/room_syncer.ts#L979-L1003)). The distinction matters operationally: 1–2 distinct renewals are normal expiry; three distinct rejected tokens in a row point at a verifier/signing-key mismatch or server clock skew and must stop rather than loop forever.

## 5. Act IV — The actor, the cold reload and the invisible `1006`

### 5.1 One pump, generations and callback-before-advance

All `RoomSyncer` work runs in one serialized `runPumpLoop` driven by dirty flags ([room_syncer.ts:1194-1211](../../sdk/ts/src/room_syncer.ts#L1194-L1211), [room_syncer.ts:1268-1294](../../sdk/ts/src/room_syncer.ts#L1268-L1294), [room_syncer.ts:1316-1347](../../sdk/ts/src/room_syncer.ts#L1316-L1347)). On each scheduled pass it prefers an opaque probe, then redaction heal, then forward catch-up, then a ready redaction at or below the cursor. There is never concurrent forward/redaction/heal work racing over the same cache or cursor.

Socket callbacks are fenced by `socketGenerationCounter` and `activeSocketGen`; every connection gets a new generation, and `handleOpen`/`handleText`/`handleClose` return immediately if the generation is stale or the epoch changed ([room_syncer.ts:774-795](../../sdk/ts/src/room_syncer.ts#L774-L795), [room_syncer.ts:830-851](../../sdk/ts/src/room_syncer.ts#L830-L851), [room_syncer.ts:873-929](../../sdk/ts/src/room_syncer.ts#L873-L929), [room_syncer.ts:1049-1057](../../sdk/ts/src/room_syncer.ts#L1049-L1057)). `stop()` sets `stoppedFlag`, increments `epoch`, cancels the lifetime signal, drops the socket, rejects waiters and resolves idle waiters; any in-flight continuation checks `isActive(epoch)` before mutating state or invoking a callback ([room_syncer.ts:630-645](../../sdk/ts/src/room_syncer.ts#L630-L645), [room_syncer.ts:458-460](../../sdk/ts/src/room_syncer.ts#L458-L460)). The index exports `RoomSyncer`, `ReadSeqSyncer`, `MessagingSession`, and the branded error guards so callers do not depend on `instanceof` across dual ESM/CJS copies ([index.ts:1-183](../../sdk/ts/src/index.ts#L1-L183), [errors.ts:1-19](../../sdk/ts/src/errors.ts#L1-L19)).

`invokeCallback` sets `delivering = true` only around the synchronous invocation frame. Synchronous reentrant calls into `start`, `catchUp`, `recordSentMessage`, `waitForSeq` or `waitForRedaction` throw `ReentrancyError`; an async callback clears the flag before awaiting, so unrelated external calls such as a UI calling `recordSentMessage` still enqueue safely while the pump remains serialized ([room_syncer.ts:1378-1405](../../sdk/ts/src/room_syncer.ts#L1378-L1405), [room_syncer.ts:462-466](../../sdk/ts/src/room_syncer.ts#L462-L466), [room_syncer.ts:2180-2204](../../sdk/ts/src/room_syncer.ts#L2180-L2204)). In `commitMessage`, `onMessage` runs first; only after it resolves does the code store the message, add tombstones to `redactedApplied`, advance `cursorValue`, clear sender ACKs, note timestamps, resolve waiters and save the cursor. If the callback rejects, the cursor/state stays unchanged, `onError` fires non-terminal, and `scheduleCallbackRetry` delays a retry with jitter ([room_syncer.ts:1420-1474](../../sdk/ts/src/room_syncer.ts#L1420-L1474)). Out-of-order history or a non-contiguous `seq` is terminal `SyncGapError`; a sender ACK `seq` at `cursor + 1` commits immediately, a higher ACK waits for history, and `recordSentMessage` caps the ACK buffer at 256 entries ([room_syncer.ts:1524-1645](../../sdk/ts/src/room_syncer.ts#L1524-L1645), [room_syncer.ts:2180-2204](../../sdk/ts/src/room_syncer.ts#L2180-L2204)). Durable cursors are saved after each committed message ([room_syncer.ts:1407-1418](../../sdk/ts/src/room_syncer.ts#L1407-L1418)); an invalid stored cursor is rejected by `WebStorageCursorStore` ([transports.ts:83-111](../../sdk/ts/src/transports.ts#L83-L111)).

### 5.2 Cold-reload healing and the post-probe range

The hardest redaction bug is a cold start. Suppose the app last saw `seq=2` (cursor `2`), closed, and while offline the room got a recall on `seq=2` (tombstone) and a new message `seq=3`. On restart `RoomSyncer` loads cursor `2` from `CursorStore`, has an empty cache and no `seedMessages`. `startInternal` sets `coldHealCursor = cursorValue` and `coldHealPending = cursorValue > 0 && !hasSeedMessages && onRedaction !== undefined` ([room_syncer.ts:661-712](../../sdk/ts/src/room_syncer.ts#L661-L712)). On first `ready` it schedules a heal; `runHeal` runs `coldReloadHeal` ([room_syncer.ts:1756-1891](../../sdk/ts/src/room_syncer.ts#L1756-L1891)):

1. The initial `before` is `coldHealCursor + 1` (so `3`), and `getHistory({ limit: pageLimit, before: 3 })` returns messages with `seq < 3` — the tail around the old cursor.
2. The anchor is `tail[last].created_at` (only server timestamps are trusted); the function checks every row against the lower bound `created_at >= anchor - 35_000_000us` using exact `epochSeconds`/`micros` comparison (`meetsHealLowerBound`, [room_syncer.ts:101-116](../../sdk/ts/src/room_syncer.ts#L101-L116)).
3. For any already-tombstoned row not yet applied, it awaits `onRedaction` idempotently before marking cache/`redactedApplied`; unredacted rows seed the cache. It pages backward by `first.seq` while the page is full and the oldest timestamp is still within 35s, rejecting backward movement that fails with `SyncGapError` ([room_syncer.ts:1987-2119](../../sdk/ts/src/room_syncer.ts#L1987-L2119)).
4. If an opaque probe or forward catch-up delivered messages above `coldHealCursor` while the socket was down and the heal ran, `cursorValue > coldHealCursor` sets `postColdHealStart = coldHealCursor`. After the cold heal, `refetchRecentRange(start, target)` re-fetches that forward range so a recall applied to a probe-delivered message above the start cursor is emitted before `healAnchor` clears ([room_syncer.ts:1794-1814](../../sdk/ts/src/room_syncer.ts#L1794-L1814)). The test `cold-reload heal also heals probe-delivered messages above start cursor` pins this exact case ([room_syncer.test.mjs:1947-1991](../../sdk/ts/test/room_syncer.test.mjs#L1947-L1991)).

For warm reconnects (cache populated), `noteHealAnchorAtLoss` captures the oldest known `newestCreatedAt` when the socket drops, so post-drop messages learned via sender ACK cannot shrink the window; on reconnect `runHeal` refetches cached unredacted messages whose timestamp meets the lower bound and clears stale sender ACKs on `ready` ([room_syncer.ts:1030-1047](../../sdk/ts/src/room_syncer.ts#L1030-L1047), [room_syncer.ts:979-1003](../../sdk/ts/src/room_syncer.ts#L979-L1003), [room_syncer.ts:1819-1891](../../sdk/ts/src/room_syncer.ts#L1819-L1891)). Live `message.redacted.v1` hints at any `seq` are queued in `redactionSeqs`; `runRedaction` fetches `{ limit: 1, after: seq - 1 }`, invokes `onRedaction` before mutating cache, and deletes the pending entry without touching `cursor` ([room_syncer.ts:1005-1017](../../sdk/ts/src/room_syncer.ts#L1005-L1017), [room_syncer.ts:1678-1754](../../sdk/ts/src/room_syncer.ts#L1678-L1754)).

### 5.3 Opaque `1006` and degraded HTTP polling

A browser does not expose the HTTP status of a failed WebSocket handshake. A `403 forbidden`, `404 not_found`, or `503` all arrive as `onclose` with code `1006` and no successful `open`. `classifyWsClose(1006, false)` returns `"opaque_probe"`; any other `1006` (opened true) is `"retryable"` ([room_syncer.ts:35-46](../../sdk/ts/src/room_syncer.ts#L35-L46)). On `opaque_probe`, `handleClose` increments `opaqueFailureCount`, emits `onDegraded({ reason: "ws_handshake" })` exactly once at count 6, sets `opaqueProbePending` and `pendingReconnectAfterOpaque`, and schedules the pump ([room_syncer.ts:1097-1106](../../sdk/ts/src/room_syncer.ts#L1097-L1106)). `runOpaqueProbe` pages `GET /messages?after=cursor` and commits messages; if HTTP itself says `404 unavailable` or `403`, or returns `last_seq < cursor`, it fails terminally instead of reconnecting forever ([room_syncer.ts:2121-2178](../../sdk/ts/src/room_syncer.ts#L2121-L2178)). After the probe, `afterPumpIdle` schedules reconnect backoff with `forceCap = opaqueFailureCount >= 6` so repeated dead handshakes do not keep hammering immediately; HTTP probing continues to provide history while degraded ([room_syncer.ts:1296-1314](../../sdk/ts/src/room_syncer.ts#L1296-L1314), [room_syncer.ts:1111-1135](../../sdk/ts/src/room_syncer.ts#L1111-L1135)). An actually opened socket resets `opaqueFailureCount` and `degradedEmitted` ([room_syncer.ts:1060-1063](../../sdk/ts/src/room_syncer.ts#L1060-L1063), [room_syncer.ts:830-836](../../sdk/ts/src/room_syncer.ts#L830-L836)).

### 5.4 `ReadSeqSyncer` and disposal order

Read receipts are monotonic on the server ([protocol.md](../contracts/protocol.md)), so the client can coalesce aggressively. `ReadSeqSyncer` keeps `desired` and `acked` sequences, `markRead(seq)` raises `desired` monotonically, and `noteServerReadSeq(seq)` folds in server-side self-send progress so the client does not send a redundant mark ([read_seq_syncer.ts:283-325](../../sdk/ts/src/read_seq_syncer.ts#L283-L325)). `scheduleDebounce` waits `min(debounceMs, pendingSince + maxWaitMs - now)` (defaults `500ms`/`2000ms`), and `sendOnce` holds at most one in-flight `POST /read`; newer marks coalesce behind it ([read_seq_syncer.ts:101-105](../../sdk/ts/src/read_seq_syncer.ts#L101-L105), [read_seq_syncer.ts:242-281](../../sdk/ts/src/read_seq_syncer.ts#L242-L281), [read_seq_syncer.ts:387-457](../../sdk/ts/src/read_seq_syncer.ts#L387-L457)). Only here is automatic monotonic retry permitted: transport/timeout/429/5xx schedule retry with jittered backoff; `400 invalid_request` rolls `desired` back to `acked` and emits a non-terminal error; `404 unavailable`/`403` are terminal; other 4xx roll back and report ([read_seq_syncer.ts:41-51](../../sdk/ts/src/read_seq_syncer.ts#L41-L51), [read_seq_syncer.ts:336-385](../../sdk/ts/src/read_seq_syncer.ts#L336-L385)). `flush()` forces a pending mark and `stop()` waits up to `stopTimeoutMs = 2000` for an in-flight request and bounded flush ([read_seq_syncer.ts:459-545](../../sdk/ts/src/read_seq_syncer.ts#L459-L545), [read_seq_syncer.ts:547-662](../../sdk/ts/src/read_seq_syncer.ts#L547-L662)). `MessagingSession.dispose()` stops room syncers, awaits all read-syncer stops/stop-flushes, and only then calls `tokens.dispose()`, then optionally removes tracked cursors when `forgetCursors: true` ([session.ts:237-278](../../sdk/ts/src/session.ts#L237-L278)); reversing those two lines would leave the final read mark unable to authenticate.

## 6. Act V — Production pools, origins, and the live stack

The development fixed pool defaults exist for good reasons and remain untouched in `cmd/messaging/main.go`; F3.2 preserved them deliberately as a baseline finding ([Chapter 6](06-one-clock-many-machines.md)). For deployments, [`deployments/production/compose.yaml`](../../deployments/production/compose.yaml#L1-L139) sets per-role defaults matching idle to open: `api` `16/16`, `worker` `4/4`, `edge` `12/12`, each with `30m` lifetime and `15m` idle time; total `32`, below the `<= 70` headroom rule ([deployments/production/compose.yaml:78-81](../../deployments/production/compose.yaml#L78-L81), [deployments/production/compose.yaml:99-102](../../deployments/production/compose.yaml#L99-L102), [deployments/production/compose.yaml:124-127](../../deployments/production/compose.yaml#L124-L127), [deployments/production/verify_production.py:43-47](../../deployments/production/verify_production.py#L43-L47)). Required values use `${VAR:?...}` interpolation on image, APP_ID, TOKEN_ISSUER, origins, passwords and PUBLIC_KEYS_FILE ([deployments/production/compose.yaml:3](../../deployments/production/compose.yaml#L3), [deployments/production/compose.yaml:10](../../deployments/production/compose.yaml#L10), [deployments/production/compose.yaml:17-18](../../deployments/production/compose.yaml#L17-L18), [deployments/production/compose.yaml:39-42](../../deployments/production/compose.yaml#L39-L42), [deployments/production/compose.yaml:73-77](../../deployments/production/compose.yaml#L73-L77), [deployments/production/compose.yaml:83](../../deployments/production/compose.yaml#L83), [deployments/production/compose.yaml:122](../../deployments/production/compose.yaml#L122), [deployments/production/compose.yaml:129](../../deployments/production/compose.yaml#L129)). If any is missing, Compose fails before creating a container.

The Redis ACL is closed to exactly four `user` lines: `default off`, `worker` (`ping` + `publish` on `messaging:v1:app:$$APP_ID:conv:*`), `edge` (`resetchannels`, `ping` + `subscribe` + `unsubscribe` on the same pattern) and `monitor` (`ping` + `info` + `pubsub` only) ([deployments/production/compose.yaml:47-55](../../deployments/production/compose.yaml#L47-L55)); `verify_production.py` checks the exact line list, absence of `testsub`/`testedge`, and that `APP_ID` reaches Redis ([verify_production.py:466-491](../../deployments/production/verify_production.py#L466-L491)). Services are read-only, drop all capabilities, disallow privilege escalation, bind only loopback host ports, mount `PUBLIC_KEYS_FILE` read-only at `/public.json` on `api` and `edge`, and keep worker/edge stop grace at `12s`/`15s` ([deployments/production/compose.yaml:4-8](../../deployments/production/compose.yaml#L4-L8), [deployments/production/compose.yaml:30-37](../../deployments/production/compose.yaml#L30-L37), [deployments/production/compose.yaml:85](../../deployments/production/compose.yaml#L85), [deployments/production/compose.yaml:92](../../deployments/production/compose.yaml#L92), [deployments/production/compose.yaml:113](../../deployments/production/compose.yaml#L113), [deployments/production/compose.yaml:131-132](../../deployments/production/compose.yaml#L131-L132)). Root [`compose.yaml:78-81`](../../compose.yaml#L78-L81), [`98-101`](../../compose.yaml#L98-L101), [`122-125`](../../compose.yaml#L122-L125) carries only empty-default role-prefixed passthroughs on the role service itself, never inside the shared anchor ([compose.yaml:11-12](../../compose.yaml#L11-L12)), so `make up`/`make verify` inherit Go defaults unchanged. `verify_production.py` asserts all of these, plus Docker-rendered production compose structure, fail-closed missing-variable rejection for every required variable, and root compose empty-value fallback: `95/95 checks passed` in the recorded run.

Origins follow the same exact-match contract as Chapter 7. `CORS_ALLOWED_ORIGINS` and `WS_ALLOWED_ORIGINS` must be comma-separated canonical `https://host[:port]` origins without path, trailing slash, query, fragment, userinfo or wildcard, omitting default port `:443`. A TLS-terminating reverse proxy forwards API traffic to `127.0.0.1:8090` and `/v1/ws` to `127.0.0.1:8092`, preserving `Upgrade`/`Connection` and the `Origin` header byte-for-byte ([deployments/production/README.md:21-38](../../deployments/production/README.md#L21-L38)). Native Android `app-plus` requests send no `Origin` and are accepted; H5 browser requests send their exact origin and receive `Access-Control-Allow-Origin` + `Vary: Origin` on success and error responses, never `*` or credentials. `TypeScriptSDKLiveIntegrationTest` runs `sdk/ts/test/live_verify.mjs` against a disposable stack with `CORS_ALLOWED_ORIGINS` and `WS_ALLOWED_ORIGINS` set to `https://app.example.com`, while `https://evil.example.com` must fail; `live_verify.mjs` asserts preflight `204`, allowed `200`/`404` CORS headers, disallowed/ops `403` with no CORS headers, raw WebSocket upgrade `403` vs `101`, and the whole live SDK lifecycle including `401` refresh, `StaleTokenError`, terminal `4403`, cursor persistence/forget, and hard `deleteGroup` followed by `404 unavailable` ([integration.py:5423-5471](../../tests/integration.py#L5423-L5471), [live_verify.mjs:208-279](../../sdk/ts/test/live_verify.mjs#L208-L279), [live_verify.mjs:292-375](../../sdk/ts/test/live_verify.mjs#L292-L375), [live_verify.mjs:435-789](../../sdk/ts/test/live_verify.mjs#L435-L789), [live_verify.mjs:791-845](../../sdk/ts/test/live_verify.mjs#L791-L845)). Schema v5 still requires draining `api`, `worker` and `edge` together, backing up PostgreSQL, running the one-shot `migrate`, starting all three on the same image, and checking `/readyz` before reopening the proxy ([deployments/production/README.md:120-139](../../deployments/production/README.md#L120-L139)).

**Invariant I8.** A production deployment sets `DB_MAX_IDLE_CONNS == DB_MAX_OPEN_CONNS` for every role with bounded total, fails closed on every required environment variable, binds only loopback behind a TLS proxy that preserves WebSocket upgrade and `Origin`, runs a closed app-scoped Redis ACL, and verifies exact-origin HTTP/WS behavior live with the real SDK.

## 7. The diagrams

### 7.1 Package, runtime and transport boundary

Read the arrows from the host inward. The host imports only the root `"."` entry on restricted runtimes; `./web` is the only module that touches standard browser/Node APIs. The core talks to the server exclusively through injected `HttpTransport` and `WebSocketTransport`; `CursorStore` and `Clock` stay host-local.

```mermaid
flowchart LR
    H["Host app or uni-app page H5 plus app-plus"] -->|"imports root entry"| CORE["@campusly/messaging-sdk core: ES2019 zero runtime deps"]
    H -->|"imports ./web only on browser or Node"| WEB["@campusly/messaging-sdk/web: Fetch, WebSocket, AbortSignal, crypto"]
    CORE --> HTTP["HttpTransport.request with raw text body"]
    CORE --> WS["WebSocketTransport.connect with at-most-once close"]
    CORE --> CUR["CursorStore load save remove with scoped keys"]
    CORE --> CLK["Clock monotonicMs timers random"]
    WEB --> FETCH["standard fetch"]
    WEB --> BWS["standard WebSocket"]
    HTTP --> API["Messaging Go API /v1 with CORS_ALLOWED_ORIGINS"]
    WS --> EDGE["messaging edge /v1/ws with WS_ALLOWED_ORIGINS"]
    API --> PG["PostgreSQL Schema v5"]
    EDGE --> PG
    EDGE --> REDIS["Redis Pub/Sub metadata-only hints"]
    HTTP -->|"401 invalid_credential retry once"| TM["TokenManager with monotonic expiry"]
    WS --> TM
    TM --> ISSUER["Core or host issuer Ed25519 token"]
```

### 7.2 `TokenManager` renewal, Core outage and concurrent `401` dedup

The sequence shows one proactive renewal window, a Core outage where the cached token remains usable down to the 5-second floor, and three concurrent HTTP requests receiving `401` with the same token and sharing one forced refresh.

```mermaid
sequenceDiagram
    autonumber
    participant App as Host request
    participant TM as TokenManager
    participant Core as Core issuer
    participant API as Messaging API
    Note over TM: startedMonoMs captured before provider returns token T1
    TM->>Core: provider reason initial
    Core-->>TM: T1 with exp minus iat at most 600s
    TM->>TM: refreshAt = expiresAtMono - min(90s, lifetime/2)
    App->>TM: getToken at refreshAt
    TM-->>App: cached T1
    TM->>Core: single-flight background refresh proactive
    Core--xTM: outage error
    TM->>TM: onRefreshError plus equal-jitter retry 1s to 30s
    App->>TM: getToken after refreshAt while outage
    TM-->>App: cached T1 because now below expiresAt minus 5s
    App->>TM: getToken at expiryFloor
    TM->>Core: await refresh
    Core--xTM: still unavailable
    alt now below expiresAtMono minus 5000
        TM-->>App: degraded fallback T1
    else 5s floor reached
        TM--xApp: TokenUnavailableError
    end
    Note over App,API: Three concurrent requests use T1 and each gets 401 invalid_credential
    App->>API: request A with T1
    API-->>App: 401 invalid_credential, zero DB mutation
    App->>TM: invalidate T1, first increments invalidationGen
    App->>API: request B with T1
    API-->>App: 401 invalid_credential
    App->>TM: invalidate T1, already rejected no generation bump
    App->>API: request C with T1
    API-->>App: 401 invalid_credential
    App->>TM: getToken forceRefresh reason rejected for A B C
    TM->>Core: one refresh flight started at current generation
    Core-->>TM: T2 different token
    TM-->>App: T2 to all three waiters
    App->>API: retry each request once with T2
    API-->>App: 200 responses
    Note over TM: If provider returns T1 again, StaleTokenError with no second HTTP call
```

### 7.3 `RoomSyncer` reconnect, cold heal, opaque probe and terminal gates

```mermaid
flowchart TD
    START["start: load durable cursor"] --> READY["wait for WebSocket ready"]
    READY --> HEALQ{"cursor above 0 and no seedMessages and onRedaction?"}
    HEALQ -->|"yes"| COLD["coldReloadHeal: probe before = cursor + 1"]
    COLD --> ANCHOR["anchor on tail last created_at; walk back within 35s; emit tombstones idempotently"]
    ANCHOR --> POSTHEAL["postColdHealStart: refetch range above start cursor"]
    HEALQ -->|"no"| FORWARD["forward catch-up after cursor; apply only seq == cursor + 1"]
    POSTHEAL --> FORWARD
    FORWARD --> HINT["hint: message.created.v1 wakes catch-up; message.redacted.v1 queued at any seq"]
    HINT --> REDACT["fetch after = seq - 1 limit 1; callback before cache mutation; no cursor rewind"]
    REDACT --> FORWARD
    READY --> CLOSE["socket close classification"]
    CLOSE -->|"4403 4408 1002"| TERM["terminal WebSocketClosedError"]
    CLOSE -->|"4401 token_refresh"| AUTH{"new token different?"}
    AUTH -->|"yes and fewer than 3 distinct tokens"| RECONNECT["immediate reconnect with fresh token"]
    AUTH -->|"same token repeated"| STALE["terminal WebSocketClosedError 4401 staleToken"]
    AUTH -->|"3 distinct tokens with no ready"| REJECT["terminal AuthRejectedError"]
    RECONNECT --> READY
    CLOSE -->|"1006 opened false opaque_probe"| COUNT["opaqueFailures plus 1; at 6 emit onDegraded ws_handshake"]
    COUNT --> PROBE["opaque HTTP probe: GET messages after cursor"]
    PROBE -->|"HTTP 404 or 403"| HTTPTERM["terminal MessagingError 404 or 403"]
    PROBE -->|"cursor ahead"| AHEAD
    PROBE -->|"retryable or success"| BACKOFF["reconnect backoff at cap when degraded; keep HTTP polling"]
    BACKOFF --> RECONNECT
    CLOSE -->|"transport or retryable code"| BACKOFF
    FORWARD -->|"last_seq below cursor"| AHEAD["terminal CursorAheadError"]
    FORWARD -->|"gap or stalled empty page"| GAP["terminal SyncGapError"]
```

The terminal gates are deliberate: `4403`/`4408`/`1002` (`classifyWsClose` lines 35-46), HTTP `404 unavailable`/`403` (`isTerminalHttpFailure` paths in forward/heal/probe), `last_seq < cursor` (`CursorAheadError`), 3 distinct-token `4401` (`AuthRejectedError`), and the opaque probe 6-strike degraded notice ([room_syncer.ts:1049-1109](../../sdk/ts/src/room_syncer.ts#L1049-L1109), [room_syncer.ts:1540-1645](../../sdk/ts/src/room_syncer.ts#L1540-L1645), [room_syncer.ts:1987-2178](../../sdk/ts/src/room_syncer.ts#L1987-L2178)).

## 8. Annotated code-reading tour

Read with the files open at `7d9da05`. Each stop names the exact range, the question the code answers, and the trap it closes.

### 8.1 Packaging and build-time guardrails

- [`package.json:1-37`](../../package.json#L1-L37): root manifest `name/version/private/sideEffects`, `main/module/types`, dual `exports` for `.`/`./web`, no `type`/`scripts`/`dependencies`/`devDependencies`, `files` allowlist.
- [`sdk/ts/tsconfig.base.json:1-19`](../../sdk/ts/tsconfig.base.json#L1-L19): ES2019 target/lib, empty `types`, strictness/erasability flags. This is the compile-time half of the `app-plus` guardrail.
- [`scripts/build_ts_sdk.sh:29-61`](../../scripts/build_ts_sdk.sh#L29-L61): isolated `.local/ts-tools` install keyed by lockfile hash, compile into ESM/CJS trees, write `{"type":"module"}`/`{"type":"commonjs"}` markers.
- [`scripts/check_ts_sdk.sh:7-96`](../../scripts/check_ts_sdk.sh#L7-L96): Node >= 22 gate, root manifest and exact TypeScript lockfile lint, no-`node_modules` walk, compile-and-diff freshness. Note the script never writes into tracked `dist/`.
- [`scripts/check_ts_sdk.sh:98-447`](../../scripts/check_ts_sdk.sh#L98-L447): banned-token scanner over non-`web` dist, including comment/string stripping and division-vs-regex self-tests; then OpenAPI schema version parity and ESM/CJS `SCHEMA_VERSION` check.
- [`scripts/check_ts_sdk.sh:449-520`](../../scripts/check_ts_sdk.sh#L449-L520): sandbox test invocation, ESM+CJS test loop, real-root `npm pack` content assertions (only manifest/README/dist; no src/test/live_verify).
- [`scripts/check_ts_sdk.sh:940-975`](../../scripts/check_ts_sdk.sh#L940-L975): consumer `tsc` under `moduleResolution: "bundler"` + `verbatimModuleSyntax` and `moduleResolution: "Node16"` with `.mts`/`.cts`.
- [`sdk/ts/test/sandbox.test.mjs:17-87`](../../sdk/ts/test/sandbox.test.mjs#L17-L87): deletes/undefines DOM/Node globals and `String.prototype.replaceAll`, asserts they are gone, then loads compiled CJS core with a relative-only loader and runs primitives, token manager, client and syncer checks.

The trap is the combination: a compiler flag alone can be revisited, and a static scanner alone misses runtime host behavior. The sandbox actually evaluates the compiled artifact in a stripped context, while the freshness diff ensures the artifact is the checked-in one.

### 8.2 Primitive cross-language validators

- [`sdk/ts/src/encoding.ts:5-41`](../../sdk/ts/src/encoding.ts#L5-L41): `utf8ByteLength`; lone surrogates count as 3 bytes to match Go `U+FFFD`.
- [`sdk/ts/src/encoding.ts:43-85`](../../sdk/ts/src/encoding.ts#L43-L85): `isGoUnicodeSpace`/`isValidMessageText`: U+0085 is whitespace, U+FEFF is not; NUL and >8192 bytes rejected.
- [`sdk/ts/src/encoding.ts:312-325`](../../sdk/ts/src/encoding.ts#L312-L325), [`462-529`](../../sdk/ts/src/encoding.ts#L462-L529): `exceedsSafeIntegerMagnitude` and `parseJsonNumber` reject fractional/exponent tokens and values outside `±(2^53-1)`.
- [`sdk/ts/src/encoding.ts:569-619`](../../sdk/ts/src/encoding.ts#L569-L619): `parseJsonObject` rejects duplicate keys and defines properties safely.
- [`sdk/ts/src/metadata.ts:4-10`](../../sdk/ts/src/metadata.ts#L4-L10), [`622-694`](../../sdk/ts/src/metadata.ts#L622-L694), [`696-777`](../../sdk/ts/src/metadata.ts#L696-L777): bounds, canonical UTF-8 byte-sorted renderer, raw-JSON unicode-escape audit. The trap is using `JSON.parse` + `JSON.stringify` with plain `.sort()` — wrong escape, key order, and surrogate behavior.
- [`sdk/ts/src/timestamp.ts:53-102`](../../sdk/ts/src/timestamp.ts#L53-L102): strict RFC 3339 UTC microsecond parser with day/month leap validation, `daysFromCivil`, and `epochUs` null beyond safe integer range. [`104-139`](../../sdk/ts/src/timestamp.ts#L104-L139): exact comparisons without relying on overflowing microsecond doubles.
- [`sdk/ts/src/jwt.ts:62-161`](../../sdk/ts/src/jwt.ts#L62-L161): untrusted header/payload decode checks `EdDSA`, `messaging+jwt`, safe integer `iat`/`exp`, `0 < exp - iat <= 600`, non-empty `sub`, optional `iss`/`app`/`kind`/`scope`. It never verifies a signature — deliberately.

### 8.3 HTTP client and auth retry

- [`sdk/ts/src/client.ts:93-138`](../../sdk/ts/src/client.ts#L93-L138): `expectInt`/`expectOptionalInt` safe-integer and minimum guards (`ProtocolError("unsafe_integer")`).
- [`sdk/ts/src/client.ts:368-381`](../../sdk/ts/src/client.ts#L368-L381): `extractErrorCode` collapses non-JSON/malformed/non-string error bodies to `http_error`.
- [`sdk/ts/src/client.ts:530-601`](../../sdk/ts/src/client.ts#L530-L601): `sendOnce` omits `Content-Type` when `body === null`; `execute` handles the single `401 invalid_credential` CAS refresh and one retry. Any other status throws `MessagingError` and is never retried.
- [`sdk/ts/src/client.ts:705-707`](../../sdk/ts/src/client.ts#L705-L707), [`787-814`](../../sdk/ts/src/client.ts#L787-L814), [`844-857`](../../sdk/ts/src/client.ts#L844-L857): `deleteGroup` sends an empty-body `body: null` POST via `requestVoid`; `sendMessage` sends a serialized JSON body via `requestJson` (with advisory metadata validation and optional-field omission); `redactMessage` sends an empty-body `body: null` POST with strict positive `seq` path validation via `requestJson`.
- [`sdk/ts/src/web.ts:161-302`](../../sdk/ts/src/web.ts#L161-L302): browser/Node fetch adapter sets `credentials: "omit"`, `cache: "no-store"`, `redirect: "error"`, `mode: "cors"`, `body: undefined` on `null`, merges headers case-insensitively, wraps timeout/abort/network/text failures as `TransportError` and returns raw `text()`. [`304-388`](../../sdk/ts/src/web.ts#L304-L388): browser WebSocket adapter folds `onerror` and `onclose` at most once and maps non-text to `onNonText`. [`390-457`](../../sdk/ts/src/web.ts#L390-L457) `fromAbortSignal`; [`491-516`](../../sdk/ts/src/web.ts#L491-L516) `createCryptoClientKey`.

### 8.4 `TokenManager`

- [`sdk/ts/src/token_manager.ts:175-212`](../../sdk/ts/src/token_manager.ts#L175-L212): defaults (`skewSafetyMs 2000`, `refreshLeadMs 90000`, `minValidityMs 5000`, retry `1000..30000`, provider timeout `10000`) and state fields.
- [`227-252`](../../sdk/ts/src/token_manager.ts#L227-L252): `rememberRejected` 8-entry `rejectedRing` and CAS `invalidate` clearing the cache and bumping `rejectionEpoch` only on current-token match while bumping `invalidationGen` on current-token match or first-seen rejection.
- [`325-395`](../../sdk/ts/src/token_manager.ts#L325-L395): provider result shape checks, `StaleTokenError` on replayed rejected token, untrusted decode, optional `sub`/`app`/`iss` expectations, monotonic `expiresAtMonoMs`/`refreshAtMonoMs` calculation.
- [`405-428`](../../sdk/ts/src/token_manager.ts#L405-L428): `startedMonoMs` captured before `launchProvider` invokes the provider; flight carries invalidation/rejection epochs.
- [`514-546`](../../sdk/ts/src/token_manager.ts#L514-L546): failure handling, `onRefreshError` isolation, degradable equal-jitter retry scheduling.
- [`652-691`](../../sdk/ts/src/token_manager.ts#L652-L691): `executeForceRefresh` refuses pre-invalidation in-flight flights and retries with `reason: "rejected"` after a stale failure.
- [`693-755`](../../sdk/ts/src/token_manager.ts#L693-L755): `getToken` branches: retry backoff window, cache load, forced refresh, early cached return, proactive background refresh, expiry await.
- [`757-789`](../../sdk/ts/src/token_manager.ts#L757-L789): fallback returns cached non-rejected token only while `now < expiresAtMonoMs - 5000`.
- [`791-807`](../../sdk/ts/src/token_manager.ts#L791-L807): terminal `dispose` cancels timers/flight, rejects waiter with `DisposedError`, clears cache.

### 8.5 `RoomSyncer`, `ReadSeqSyncer`, `MessagingSession`

- [`sdk/ts/src/room_syncer.ts:35-46`](../../sdk/ts/src/room_syncer.ts#L35-L46): `classifyWsClose` matrix (`4401` refresh, `4403`/`4408`/`1002` terminal, `1006 opened:false` opaque probe, everything else retryable).
- [`304-439`](../../sdk/ts/src/room_syncer.ts#L304-L439): constructor options/defaults (`pageLimit 50`, `healWindowMicros 35000000`, `emptyRetryDelayMs 50`, `maxEmptyRetries 3`, `backoffBaseMs 100`, `backoffMaxMs 2000`), seeded cache.
- [`630-712`](../../sdk/ts/src/room_syncer.ts#L630-L712): `stop()` epoch/stop guarantees; `startInternal` loads durable cursor and sets `coldHealCursor`/`coldHealPending`, clears stale sender ACKs.
- [`714-828`](../../sdk/ts/src/room_syncer.ts#L714-L828): token fetch with `minValidityMs: 30000`, auth-retry stale-token gate, socket generation minting and handler binding.
- [`830-929`](../../sdk/ts/src/room_syncer.ts#L830-L929): auth frame write after open; binary/non-text protocol violation; strict `ready` before hint, exact-key frames, hint validation.
- [`979-1109`](../../sdk/ts/src/room_syncer.ts#L979-L1109): `handleReady` resets auth streak/opaque counters, notes heal/timestamps, clears sender ACKs on reconnect; `handleHint` dedups 256-entry event ring and queues redactions; `handleClose` classifies, tracks 3 distinct tokens, probes opaque, schedules backoff.
- [`1194-1347`](../../sdk/ts/src/room_syncer.ts#L1194-L1347): dirty-flag `hasPumpWork`, pump scheduling/idle, single pump priority order.
- [`1378-1474`](../../sdk/ts/src/room_syncer.ts#L1378-L1474): callback-before-commit/reentrancy guard, durable cursor save, tombstone cache mutation, waiters.
- [`1540-1645`](../../sdk/ts/src/room_syncer.ts#L1540-L1645): forward paging, sender ACK drain, `CursorAheadError`, contiguous apply and `SyncGapError`, page complete/stall handling.
- [`1756-1891`](../../sdk/ts/src/room_syncer.ts#L1756-L1891): `runHeal` cold/probe range/post-cold ordering and warm reconnect heal.
- [`1987-2119`](../../sdk/ts/src/room_syncer.ts#L1987-L2119): `coldReloadHeal` backward walk from `before = coldHealBefore`, anchor from tail, lower-bound filter, idempotent redaction callback before cache update.
- [`2121-2204`](../../sdk/ts/src/room_syncer.ts#L2121-L2204): `runOpaqueProbe` HTTP probe, terminal handling; `recordSentMessage` ACK buffer cap and no cursor jump.
- [`sdk/ts/src/read_seq_syncer.ts:41-51`](../../sdk/ts/src/read_seq_syncer.ts#L41-L51), [`101-105`](../../sdk/ts/src/read_seq_syncer.ts#L101-L105), [`242-325`](../../sdk/ts/src/read_seq_syncer.ts#L242-L325), [`336-385`](../../sdk/ts/src/read_seq_syncer.ts#L336-L385), [`459-545`](../../sdk/ts/src/read_seq_syncer.ts#L459-L545): terminal classifier, debounce/maxWait defaults, monotonic mark/server-seq coalescing, failure rollback/retry policy, flush.
- [`sdk/ts/src/session.ts:237-278`](../../sdk/ts/src/session.ts#L237-L278): dispose order — stop room syncers, await read syncers, then `tokens.dispose()`, then optional `forgetCursors`.
- [`sdk/ts/src/transports.ts:4-58`](../../sdk/ts/src/transports.ts#L4-L58), [`83-156`](../../sdk/ts/src/transports.ts#L83-L156): transport interfaces, scoped key `msg:v1:<scope>:<conversationId>`, corrupt cursor rejection/mapping, `WebStorageCursorStore`.

### 8.6 Shared fixtures and production checks

- [`tests/fixtures/v1/README.md:25-69`](../../tests/fixtures/v1/README.md#L25-L69): raw `body_text` precision rule, `sdks` tags, non-silent gap policy, TS-only rationale list.
- [`tests/fixtures/v1/manifest.json:1-42`](../../tests/fixtures/v1/manifest.json#L1-L42): format 1, schema v5, exact 20 operations, 14 fixture files.
- [`tests/test_sdk_fixtures.py:44-82`](../../tests/test_sdk_fixtures.py#L44-L82): expected operations/files and SDK tags; [`174-185`](../../tests/test_sdk_fixtures.py#L174-L185) entity yield; [`741-753`](../../tests/test_sdk_fixtures.py#L741-L753) OpenAPI 20-operation coverage; [`2052-2058`](../../tests/test_sdk_fixtures.py#L2052-L2058) gap-report printing and mismatch assertion.
- [`sdk/ts/test/fixtures.test.mjs:805-884`](../../sdk/ts/test/fixtures.test.mjs#L805-L884): TS fixture manifest/OpenAPI/required-file validation; [`59-100`](../../sdk/ts/test/fixtures.test.mjs#L59-L100) tag validation and `prepareVector`; [`1183-1190`](../../sdk/ts/test/fixtures.test.mjs#L1183-L1190) `TS fixture summary`.
- [`deployments/production/compose.yaml:1-139`](../../deployments/production/compose.yaml#L1-L139), [`deployments/production/verify_production.py:278-350`](../../deployments/production/verify_production.py#L278-L350), [`437-542`](../../deployments/production/verify_production.py#L437-L542), [`922-931`](../../deployments/production/verify_production.py#L922-L931): compose template, env/pool checks, pool/Redis/hardening checks, PASS/FAIL summary.
- [`compose.yaml:11-12`](../../compose.yaml#L11-L12), [`51-56`](../../compose.yaml#L51-L56), [`78-81`](../../compose.yaml#L78-L81), [`98-101`](../../compose.yaml#L98-L101), [`122-125`](../../compose.yaml#L122-L125): dev anchor untouched, dev Redis ACL, role-prefixed empty-default passthroughs.
- [`sdk/ts/test/live_verify.mjs:208-279`](../../sdk/ts/test/live_verify.mjs#L208-L279), [`292-375`](../../sdk/ts/test/live_verify.mjs#L292-L375), [`435-789`](../../sdk/ts/test/live_verify.mjs#L435-L789), [`791-845`](../../sdk/ts/test/live_verify.mjs#L791-L845): live HTTP CORS, raw WebSocket origin upgrade, full SDK lifecycle and cleanup/export checks.
- [`tests/integration.py:1286`](../../tests/integration.py#L1286), [`3156`](../../tests/integration.py#L3156), [`5243`](../../tests/integration.py#L5243), [`5423-5471`](../../tests/integration.py#L5423-L5471): `PostgresMessagingTests` base, `LiveEdgeIntegrationTest`, `CORSIntegrationTest`, and `TypeScriptSDKLiveIntegrationTest` (which subclasses `PostgresMessagingTests`, not `LiveEdgeIntegrationTest`, so the 11 live-edge tests are not duplicated; total remains 95).

The trap in the fixtures is silent skipping. `prepareVector` pushes every skipped non-`ts` id into `summary.skipped`, and `runFixtureCorpus` prints both executed and skipped counts; Python's `tearDownModule` prints every `skipped_ts_only` id and fails if executed ids differ from expected. A new vector tagged `["python"]` that is never executed fails; a new file missing from `manifest.json` fails; a manifest file missing on disk fails.

## 9. Hands-on local fault drills

These drills are deterministic and safe on the development workstation. Drills 1, 2, 3 and 5 need no running database; drill 4 uses the disposable sentinel-guarded Compose lab. Ensure `node --version` is `v22` or newer (`v24.14.1` was used for verification) and put Go on `PATH` for `make verify` if missing:

```bash
command -v go >/dev/null || export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
node --version
```

### 9.1 Drill 1 — runtime purity, freshness, pack and dual-module tests

This proves the SDK package boundary end to end: freshness diff against committed `dist/`, banned-token scan, schema parity, stripped V8 sandbox, 79 ESM + 79 CJS tests including 279 shared fixtures, and the `npm pack` consumer smoke with `tsc` bundler/node16.

```bash
bash scripts/check_ts_sdk.sh
```

Expected (verbatim shape from the recorded run, timings vary):

```text
Built TypeScript SDK into .../.local/ts-dist-check
✔ compiled core SDK runs inside a stripped Android app-plus style V8 VM (...)
ℹ pass 1
=== node --test TypeScript SDK (esm) ===
TS fixture summary (esm): executed=279 skipped=0
ℹ tests 79
ℹ pass 79
ℹ fail 0
=== node --test TypeScript SDK (cjs) ===
TS fixture summary (cjs): executed=279 skipped=0
ℹ tests 79
ℹ pass 79
ℹ fail 0
esm consumer smoke ok
cjs consumer smoke ok
check_ts_sdk.sh: all TypeScript SDK checks passed
```

If the first run needs to install `typescript@5.9.3` into `.local/ts-tools/`, npm uses the network once; the repo remains clean. To see the freshness guard work, edit a comment in `sdk/ts/src/clock.ts` without rebuilding and re-run: `diff -ru` fails until `bash scripts/build_ts_sdk.sh` updates `sdk/ts/dist/` (then revert the edit). That is the enforced boundary against stale committed output.

### 9.2 Drill 2 — Python reference parity and the non-silent skip report

This proves the shared corpus is executed against the real unmodified Python SDK and that the 75 TS-only entities are listed explicitly rather than silently ignored.

```bash
python3 -B -m unittest tests/test_sdk_fixtures.py
```

Expected: `Ran 23 tests in ...` and `OK`, preceded by:

```text
.......................[python fixtures] executed=204 skipped_ts_only=75 ids=[auth_no_retry_403_scope_denied,...,text_whitespace_only_invalid]

----------------------------------------------------------------------
Ran 23 tests in 3.368s

OK
```

Read one skipped id, for example `opaque_1006_six_times_emits_degraded_ws_handshake` or `metadata_utf8_byte_key_sort`, in `tests/fixtures/v1/README.md:35-69`: these are TS-only because the Python reference client has no `TokenManager`, always emits `limit=50`, has no pure-JS metadata/text primitives, and has no TS-first cold-reload/opaque-probe traces. The Python test failing on a missing or altered fixture proves the corpus is not optional.

### 9.3 Drill 3 — Production template checks and fail-closed env

This proves `idle == open` pools, bounded total, the closed Redis ACL, hardening, loopback binds, canonical origins, root compose passthrough isolation, and documentation presence; then proves Compose refuses to start without a required secret.

```bash
python3 -B deployments/production/verify_production.py
env -i PATH="$PATH" docker compose -f deployments/production/compose.yaml config
```

Expected: the first command prints 95 `PASS ...` lines ending `95/95 checks passed` (with Docker available for the rendered-compose checks; without Docker it prints a `SKIP docker compose rendering checks` line and runs the static subset). The second must fail before rendering with:

```text
error while interpolating x-engine.image: required variable MESSAGING_IMAGE is missing a value: set MESSAGING_IMAGE
```

Try removing a different required key from a copy of `production.env.example` (for example `APP_ID`) and `docker compose --env-file <copy> -f deployments/production/compose.yaml config` fails on the `:?` interpolation. To see a valid render, copy `production.env.example` to a temporary mode-0600 file and point `PUBLIC_KEYS_FILE` at an existing readable file; the config renders without starting containers. Never start production compose against the dev volume.

### 9.4 Drill 4 — Live TypeScript SDK plus exact-origin HTTP/WS verification

This proves the SDK works against the real Go API, worker and edge on Schema v5, including exact-origin CORS, WebSocket origin rejection/acceptance, live hints, tombstones, read state, token retry, terminal revocation and hard deletion. It runs as part of the disposable full gate:

```bash
make verify
```

Expected in the output: the 4 smoke `PASS` lines, post-smoke `Ran 107 tests ... OK`, `tests/integration.py` listing all 95 tests including `test_typescript_sdk_and_origin_enforcement_live (__main__.TypeScriptSDKLiveIntegrationTest.test_typescript_sdk_and_origin_enforcement_live) ... ok`, then:

```text
Ran 95 tests in 312.185s

OK
```

and container/image/volume/network teardown. The integration test itself starts a dedicated disposable `api`/`worker`/`edge` with `CORS_ALLOWED_ORIGINS=https://app.example.com` and `WS_ALLOWED_ORIGINS=https://app.example.com` and executes `node sdk/ts/test/live_verify.mjs`; inside that script, `PASS HTTP CORS exact-origin enforcement`, `PASS WebSocket Origin upgrade enforcement`, `PASS SDK TokenManager 401 invalid_credential single-refresh retry and StaleTokenError`, `PASS SDK RoomSyncer terminal 4403 revocation close and reconnect halt`, `PASS SDK deleteGroup hard deletion and subsequent getHistory 404 unavailable`, and `PASS TypeScript SDK and CORS/Origin live verification complete` correspond to the assertions at [`live_verify.mjs:208-279`](../../sdk/ts/test/live_verify.mjs#L208-L279), [`292-375`](../../sdk/ts/test/live_verify.mjs#L292-L375), [`435-789`](../../sdk/ts/test/live_verify.mjs#L435-L789), [`791-845`](../../sdk/ts/test/live_verify.mjs#L791-L845). If `make verify` fails, logs are archived under `.local/verify-failure-<project>.log` by [`scripts/verify.sh:14-26`](../../scripts/verify.sh#L14-L26); inspect them before re-running. `make down` cleans up the dev lab; `make reset` removes its branch-scoped volume.

### 9.5 Drill 5 — Deterministic token-outage and sync-healing unit tests

This isolates the pure state machines in CJS or ESM without Docker or network and shows that the fake clock drives every branch deterministically.

```bash
CAMPUSLY_TS_SDK_KIND=esm node --test sdk/ts/test/token_manager.test.mjs
CAMPUSLY_TS_SDK_KIND=cjs node --test sdk/ts/test/room_syncer.test.mjs
```

Expected: all listed `TokenManager` tests pass (including `TokenManager preserves degraded continuity through issuer outage until 5s floor`, `TokenManager CAS invalidate, rejected ring and StaleTokenError`, `TokenManager forceRefresh rejected never joins a pre-invalidation in-flight refresh`) and all `RoomSyncer` tests pass (including `RoomSyncer cold-reload heal also heals probe-delivered messages above start cursor`, `RoomSyncer degrades after six consecutive opaque handshake failures and keeps polling`, `RoomSyncer three consecutive distinct-token 4401 closes trip AuthRejectedError and ready resets the streak`, and `MessagingSession.dispose() flushes pending ReadSeqSyncer marks before disposing TokenManager`), with zero failures. There is no `sleep` in these tests: `FakeClock` controls every timer and every barrier is a promise resolve, which is why the exact threshold behavior is observable.

## 10. Supervisor walkthrough Q&A

Answer each in the order: invariant, mechanism, evidence, disproof.

### Q1. Why does the repository root carry `package.json` with `files: ["sdk/ts/dist/", "sdk/ts/README.md"]` and no scripts or dependencies?

**Model answer.** `npm` git dependencies do not support `#subdirectory=`, so a package inside `sdk/ts/` cannot be installed directly from the repo URL. The root manifest makes the repo itself the package while excluding Go, Python, fixtures and tests from the tarball. Omitting `scripts` (especially `prepare`) and dependencies means `npm ci --ignore-scripts` needs no network or build step at install time, and `private: true` prevents accidental registry publication. Committed `sdk/ts/dist/` with dual ESM/CJS module markers serves both Vite/`bundler` and CommonJS test harnesses. `check_ts_sdk.sh` lints the manifest keys, ensures no `node_modules`, diffs a fresh compile against `dist/`, and packs the real root to assert the tarball contents ([package.json:1-37](../../package.json#L1-L37), [check_ts_sdk.sh:14-96](../../scripts/check_ts_sdk.sh#L14-L96), [check_ts_sdk.sh:466-520](../../scripts/check_ts_sdk.sh#L466-L520)).

**Disproof.** Add a `prepare` script or a runtime dependency and run `npm ci --ignore-scripts` in a consumer; the install behavior changes or fails. Add `#subdirectory=sdk/ts` to the git URL and `npm` rejects it. Edit `src/` without rebuilding `dist/` and `make check` fails at the `diff -ru` step.

### Q2. How do you know the shared core never touches browser or Node globals in Android `app-plus`?

**Model answer.** Compile-time: `tsconfig.base.json` sets `lib: ["ES2019"]`, `types: []`, `erasableSyntaxOnly` and strict flags, so `window`, `fetch`, `URL`, `AbortController`, `Buffer`, `process`, `?.`, `??` and `.replaceAll` either fail type-checking or erase/parse differently; host I/O is injected via `HttpTransport`/`WebSocketTransport`/`CursorStore`/`Clock`, with only `defaultClock` touching `setTimeout`/`Date.now`/`Math.random` ([tsconfig.base.json:1-19](../../sdk/ts/tsconfig.base.json#L1-L19), [transports.ts:4-58](../../sdk/ts/src/transports.ts#L4-L58), [clock.ts:82-109](../../sdk/ts/src/clock.ts#L82-L109)). Build-time: `check_ts_sdk.sh` scans non-`web` dist for banned words and `?.`/`??` after stripping comments/strings. Runtime: `sandbox.test.mjs` evaluates the compiled CJS core in a `node:vm` context with those globals deleted/undefined and exercises primitives, `TokenManager`, client and syncer behavior ([sandbox.test.mjs:17-87](../../sdk/ts/test/sandbox.test.mjs#L17-L87), [check_ts_sdk.sh:380-447](../../scripts/check_ts_sdk.sh#L380-L447)).

**Disproof.** Move a `fetch` or `new URL` call into `sdk/ts/src/client.ts`; type-check or banned scan fails. Use a banned global via `globalThis["window"]` or `eval` outside the scan's reach; the sandbox's stripped VM still fails when executed, and `globalThis` itself is banned. Delete `check_ts_sdk.sh` and ship a `dist/` built for DOM; `sandbox.test.mjs` fails on the undeclared global.

### Q3. Why are response bodies and fixtures stored as raw text, and why does JavaScript reject `9007199254740993`?

**Model answer.** JavaScript numbers are doubles; only integers up to `2^53 - 1 = 9007199254740991` are exact. The engine has `int64` wire fields (`seq`, `last_seq`, `read_seq`, `unread_count`, `reply_to_seq`) and Python accepts arbitrary-precision ints, so a fixture loader calling `JSON.parse` would silently collapse `2^53` and `2^53 + 1`. Fixtures therefore store `body_text`/`frame_text`/`raw_json` as raw strings ([fixtures README:25-33](../../tests/fixtures/v1/README.md#L25-L33)). The SDK's strict parser scans raw text, rejects exponent/fraction tokens on integer fields, checks normalized digit length against `9007199254740991`, rejects duplicate keys, and `expectInt` throws `ProtocolError("unsafe_integer")` if any response value exceeds the safe range ([encoding.ts:312-325](../../sdk/ts/src/encoding.ts#L312-L325), [encoding.ts:462-529](../../sdk/ts/src/encoding.ts#L462-L529), [client.ts:93-113](../../sdk/ts/src/client.ts#L93-L113)). The `http/*.json` and `json/integers.json` vectors assert exact `expect_ts` outcomes across `0`, `1`, `2^53-1`, `2^53`, `2^53+1`, `2^63-1`, `2^63`, `-1`, `1.0`, `"1"`, `true`.

**Disproof.** Run `JSON.parse('{"seq":9007199254740993}').seq === 9007199254740992` in Node; precision is lost. Feed a `Message` with `"seq": 9007199254740992` through the TS client; it throws `unsafe_integer` instead of returning a wrong sequence. Change `metadata` keys to use UTF-16 `.sort()` and the `metadata_utf8_byte_key_sort` vector fails on `"\uFFFF"` vs `😀`.

### Q4. Why does `TokenManager` preserve a cached token during a Core outage, and how does it prevent a concurrent 401 storm?

**Model answer.** Capturing `startedMonoMs` before the provider call prevents wall-clock jumps from shifting expiry ([token_manager.ts:405-428](../../sdk/ts/src/token_manager.ts#L405-L428)). One proactive flight is shared by all callers; when the provider fails and `now < expiresAtMonoMs - 5000`, `awaitFlightWithFallback` returns the non-rejected cached token and notifies `onRefreshError`, preserving active requests/sockets through a Core outage until the 5-second floor ([token_manager.ts:757-789](../../sdk/ts/src/token_manager.ts#L757-L789)). For `401 invalid_credential`, the API verified the token in stateless middleware before any handler, so retrying the request once (including mutations) cannot duplicate a write. `invalidate(token)` uses CAS generation: only the current token clears cache and bumps generation, and records the token in an 8-entry ring; concurrent callers join the flight whose start generation is current, while a pre-invalidation flight is abandoned ([token_manager.ts:227-252](../../sdk/ts/src/token_manager.ts#L227-L252), [client.ts:558-601](../../sdk/ts/src/client.ts#L558-L601), [token_manager.ts:652-691](../../sdk/ts/src/token_manager.ts#L652-L691)). A provider replaying a rejected token triggers `StaleTokenError` without a second request.

**Disproof.** Set the wall clock forward an hour after the provider returns and observe `getToken` still respects the original monotonic refresh point. Fail the provider after the refresh window but before the 5s floor; a request still succeeds with the cached token. Let three concurrent 401s invalidate the same token and count provider calls: one refresh (plus initial), not three. Return the rejected token string from the provider and observe `StaleTokenError` and `http_calls` unchanged. Set `TokenManager` absent and observe no automatic 401 retry.

### Q5. Why does cold-reload healing need both a backward probe and a forward range refetch?

**Model answer.** On cold start with cursor `2`, `seedMessages: []` and an `onRedaction` callback, the client has no cached bodies and must find recalls that happened while it was closed. `coldReloadHeal` starts at `before = 3`, takes the tail page's last `created_at` as anchor, and walks backward while rows are within 35 seconds, emitting idempotent `onRedaction` for tombstones ([room_syncer.ts:1987-2119](../../sdk/ts/src/room_syncer.ts#L1987-L2119)). Meanwhile the socket may fail opaquely (`1006 opened:false`), causing the HTTP probe to deliver `seq=3` above the old cursor before the socket ever reaches `ready`; if a sender then recalls `seq=3` while the socket is still down, the backward walk (which only covers `seq < 3`) cannot see that tombstone. `runHeal` therefore records `postColdHealStart = coldHealCursor` whenever `cursorValue` advanced past it and calls `refetchRecentRange(start, currentCursor)` after the cold heal, healing probe-delivered messages above the start cursor ([room_syncer.ts:1794-1814](../../sdk/ts/src/room_syncer.ts#L1794-L1814), [room_syncer.test.mjs:1947-1991](../../sdk/ts/test/room_syncer.test.mjs#L1947-L1991)). Warm reconnects instead anchor at socket loss so later sender ACKs cannot shrink the window.

**Disproof.** Delete the `postColdHealStart` range branch and run the `cold-reload heal also heals probe-delivered messages above start cursor` test; `seq=3` remains stale and no second redaction fires. Anchor the heal at reconnect time using newest message after the drop; a boundary message slightly outside 35s is missed.

### Q6. Why does close code `1006` with `opened: false` get an HTTP probe, and what is the degraded state?

**Model answer.** Browsers and `uni.connectSocket` collapse non-101 upgrade failures (`403`, `404`, `503`) into `1006` with no open, so the SDK cannot distinguish a permanent denial from a transient network failure from the close event alone. `classifyWsClose(1006, false)` returns `opaque_probe`; the syncer runs one `GET /messages?after=cursor` probe before WebSocket backoff ([room_syncer.ts:35-46](../../sdk/ts/src/room_syncer.ts#L35-L46), [room_syncer.ts:1097-1106](../../sdk/ts/src/room_syncer.ts#L1097-L1106), [room_syncer.ts:2121-2178](../../sdk/ts/src/room_syncer.ts#L2121-L2178)). A terminal HTTP `404 unavailable` or `403` converts to a terminal stop (revocation/deletion); otherwise the probe delivers any readable history. After 6 consecutive opaque failures it emits `onDegraded({ reason: "ws_handshake" })` once and schedules reconnect at the backoff cap while HTTP polling continues to provide history. A successful open/ready resets the counter and degraded flag ([room_syncer.ts:830-836](../../sdk/ts/src/room_syncer.ts#L830-L836), [room_syncer.ts:979-984](../../sdk/ts/src/room_syncer.ts#L979-L984), [room_syncer.ts:1060-1063](../../sdk/ts/src/room_syncer.ts#L1060-L1063)).

**Disproof.** Stop the edge while the API remains up; with `1006 opened:false` the probe still fetches history. Return HTTP `404 unavailable` from history during the probe and observe terminal stop rather than retry loop. Remove the 6-strike guard and the `RoomSyncer degrades after six consecutive opaque handshake failures and keeps polling` test fails because no degraded callback is emitted.

### Q7. Why must `MessagingSession.dispose()` flush read syncers before disposing `TokenManager`?

**Model answer.** `ReadSeqSyncer` debounces marks by default (`500ms`, `maxWait 2000ms`), so a user may leave a room and switch accounts while a read mark is still pending. `MessagingSession.dispose()` stops room syncers, awaits every read syncer's `stop()` (which performs a bounded final flush using a still-valid token), and only then calls `tokens.dispose()`; afterwards it optionally removes tracked cursor keys when `forgetCursors: true` ([session.ts:237-278](../../sdk/ts/src/session.ts#L237-L278), [read_seq_syncer.ts:547-662](../../sdk/ts/src/read_seq_syncer.ts#L547-L662)). If token disposal ran first, the final flush would call `getToken()` on a disposed manager and reject with `DisposedError`, losing the last read receipt or producing an avoidable error.

**Disproof.** Reverse the await and `tokens.dispose()` lines and run `MessagingSession.dispose() flushes pending ReadSeqSyncer marks before disposing TokenManager`; the mark request never reaches the HTTP transport and the token waiter rejects. Also verify `forgetCursors` removes `msg:v1:<scope>:<conversationId>` while normal dispose keeps it ([transports.ts:56-58](../../sdk/ts/src/transports.ts#L56-L58)).

### Q8. Why must production set `DB_MAX_IDLE_CONNS == DB_MAX_OPEN_CONNS` and keep CORS/WS origins exact?

**Model answer.** Go's `database/sql` closes connections above `MaxIdleConns`; F3.2 observed `MaxIdleConns=4` against `MaxOpenConns=16/12` causing 62–76 idle closes/s, PostgreSQL backend fork churn, and `system` CPU above `user` CPU with handler means hundreds of times raw SQL time ([Chapter 6](06-one-clock-many-machines.md)). The production template sets `api 16/16`, `worker 4/4`, `edge 12/12`, total `32 <= 70`, leaving headroom under PostgreSQL's default 100 connections; the binary rejects `idle > open` and non-positive/non-Go durations ([deployments/production/README.md:55-79](../../deployments/production/README.md#L55-L79), [deployments/production/compose.yaml:78-81](../../deployments/production/compose.yaml#L78-L81), [deployments/production/compose.yaml:99-102](../../deployments/production/compose.yaml#L99-L102), [deployments/production/compose.yaml:124-127](../../deployments/production/compose.yaml#L124-L127)). Root compose keeps empty-default role-prefixed passthroughs outside the shared anchor so dev/verify defaults remain untouched. Origins are exact-match with no wildcard/path/`*`/`null` because a browser's `Origin` is a sensitive authority boundary: allowed origins get exact `Access-Control-Allow-Origin: <origin>` + `Vary: Origin` on all responses, disallowed present origins get `403 forbidden` with no CORS headers, ops routes reject every present origin, and the edge compares WS `Origin` byte-for-byte through the shared parser ([deployments/production/README.md:81-118](../../deployments/production/README.md#L81-L118), [protocol.md](../contracts/protocol.md)).

**Disproof.** Set `API_DB_MAX_IDLE_CONNS=4` with open `16` and watch backend churn metrics or verify_production fail. Set `CORS_ALLOWED_ORIGINS=https://app.example.com:443` or `*`; browsers omit default ports and wildcard/credential combinations are rejected, and `verify_production.py` fails canonical origin validation. Send an allowed origin to `/metrics` and observe `403 {"error":"forbidden"}` with no `Access-Control-Allow-Origin`.

## 11. What this chapter does not claim

This is teaching material for the F7.2a implementation verified locally at `7d9da05`, not a claim of production deployment, npm publication, or downstream integration.

- **Teach-back or remote publication.** Local verification at `7d9da05` and owner acceptance on 15 December 2026 (`e73070d` / `f7.2a-verified`) establish only the bounded correctness claims in [F7.2a evidence](../engineering/evidence/F7.2a.md); they do not establish teach-back, remote push/PR, npm publish, or deployment.
- **F7.2b Core/H5 integration.** `CAMS` (`staging` at `89f46bf`) and `cams-h5` (`feat/chat-assistant-ux` at `d8d393a`) were read-only baselines only; F7.2a made zero edits to them. The downstream contract is in [integration-guide.md §6](../contracts/integration-guide.md), but actual token issuance, Core APIs, uni-app adapters and H5 UI wiring are separately authorized F7.2b work.
- **Real-device Android `app-plus` execution.** The `node:vm` sandbox and banned-token scan mechanically enforce the documented `app-plus` guardrails, but F7.2a does not run an actual Android APK or V8 device. Real device verification belongs to F7.2b.
- **JavaScript beyond the safe-integer range.** The SDK intentionally rejects wire `int64` values outside `±(2^53 - 1)` rather than implementing BigInt wire DTOs; sequences above that boundary are a known JavaScript constraint, not silently truncated.
- **Browser/WebView handshake opacity.** Opaque `1006 opened:false` remains opaque; the SDK mitigates it with an HTTP probe and degraded polling, not by recovering the hidden HTTP status.
- **Committed `sdk/ts/dist` freshness at install time.** Freshness is enforced by `check_ts_sdk.sh` in the repository, not by a git-install build hook (lifecycle scripts are deliberately prohibited). A consumer pinning a SHA trusts that gate ran on that SHA.
- **Throughput, benchmark, or Schema v5 performance claims.** F7.2a is correctness and operational-configuration evidence; F3.2 remains the performance baseline and Schema v5 has no new benchmark. F8 durable consumers and F4/F5 remain separately authorized.

## 12. Evidence and acceptance

The verified code and test revision for this chapter is `7d9da05` (`7d9da05633f21ae63cb3a14615e85dc3127acc02`) on branch `f7.2a/ts-sdk-readiness`, branched from local `main` `fd2bced` (`fd2bced42852fc7aad138d610fb25cb498369c03`, which carried the frozen F7.2a design ADR and kickoff brief above `f7.1-verified` `b8bb9d6`). Raw `make check` and `make verify` excerpts committed at `cdbc355` (`cdbc355494e145e4adfa1c6ec418dfac08f8d14d`) are [check-7d9da05.txt](../engineering/evidence/check-7d9da05.txt) and [integration-7d9da05.txt](../engineering/evidence/integration-7d9da05.txt); the bounded claims and exit record are [F7.2a evidence](../engineering/evidence/F7.2a.md) and [F7.2a handoff](../handoff/F7.2a.md). The frozen design is [typescript-sdk.md](../decisions/typescript-sdk.md), the generic integration contract is [integration-guide.md](../contracts/integration-guide.md), and the wire contract remains [protocol.md](../contracts/protocol.md) with [api/openapi.yaml](../../api/openapi.yaml) at Schema v5.

At `7d9da05`, `make check` exited `0` with Go `vet` and 12 tested engine packages plus `f32proxy` under `-race` (`cmd/f3load` has no test files), 107/107 Python SDK tests, 23/23 Python fixture tests (`executed=204 skipped_ts_only=75`), 95/95 production template checks, the TypeScript SDK checks (sandbox `1/1`, ESM `79/79` and CJS `79/79`, `279/279` fixtures with `0` skipped in each, `npm pack` + `tsc` bundler/node16 consumer smoke), and 16/44/41/77 F3.1/F3.2 analysis and telemetry tests. `make verify` exited `0` with 4/4 smoke checks, 107/107 post-smoke SDK tests in `13.311s`, and 95/95 real-PostgreSQL + real-Redis + real-edge integration tests in `312.185s`, including `TypeScriptSDKLiveIntegrationTest.test_typescript_sdk_and_origin_enforcement_live`, followed by clean teardown. These are correctness, compatibility and operational-configuration observations, not a benchmark or production deployment. Owner acceptance was recorded on 15 December 2026 (locally merged at `e73070d` and tagged `f7.2a-verified`); teach-back and any remote push/PR/publish remain separate and pending.
