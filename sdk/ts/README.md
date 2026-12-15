# `@campusly/messaging-sdk`

Zero-runtime-dependency TypeScript client for the generic v1 messaging engine (HTTP `/v1` and WebSocket hints, Schema v5). Dual ESM/CommonJS output with no build scripts at install time.

## Install (SHA-pinned git dependency)

Pin an exact 40-character commit SHA. The package has no `prepare`/`install` lifecycle scripts, no dependencies, and packs only `package.json`, the repository-root `README.md` (automatically included by `npm pack`), this README, and `sdk/ts/dist/`:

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

## Exports

- `@campusly/messaging-sdk` — pure-ES2019 core: `MessagingClient`, `TokenManager`, `RoomSyncer`, `ReadSeqSyncer`, `MessagingSession`, `MemoryCursorStore`, `WebStorageCursorStore`, wire DTO types, branded errors + guards, `validateMetadata`, `parseRfc3339Micros`, `utf8ByteLength`, `newClientKey`, `createCancelSource`, `classifyWsClose`.
- `@campusly/messaging-sdk/web` — standard web/Node adapters: `createFetchHttpTransport`, `createBrowserWebSocketTransport`, `fromAbortSignal`, `createCryptoClientKey`.

Core code never references `window`, `document`, `navigator`, `localStorage`, `URL`, `URLSearchParams`, `TextEncoder`, `TextDecoder`, `atob`, `btoa`, `AbortController`, `Buffer`, `process`, optional chaining, nullish coalescing, or `String.prototype.replaceAll`. Host I/O is injected through the interfaces below, so the core runs in browsers, Node >= 22, and restricted WebViews (including `uni-app` Android `app-plus` V8 logic runtimes).

## Quick start

```ts
import {
  MessagingClient,
  TokenManager,
  RoomSyncer,
  ReadSeqSyncer,
  newClientKey,
  isMessagingError,
  type Message,
} from "@campusly/messaging-sdk";
import {
  createFetchHttpTransport,
  createBrowserWebSocketTransport,
  createCryptoClientKey,
} from "@campusly/messaging-sdk/web";

const tokens = new TokenManager({
  expectedSub: "alice",
  expectedApp: "app-id",
  provider: async () => {
    const reply = await fetch("/core/token"); // your host issuer
    const body = await reply.json();
    return { token: body.token, expiresIn: body.expiresIn };
  },
  onRefreshError: (error) => console.warn("token refresh failed", error),
});

const client = new MessagingClient({
  baseUrl: "https://messaging.example.com",
  http: createFetchHttpTransport({ timeoutMs: 15000 }),
  tokens,
});

const message = await client.sendMessage("conversation-id", {
  client_key: await newClientKey("send"),
  text: "hello",
});
```

The SDK validates response `int64` fields strictly and surfaces failures as branded errors (`isMessagingError`, `isProtocolError`, `isTransportError`, `isWebSocketClosedError`, `isSyncGapError`, `isCursorAheadError`, `isStaleTokenError`, `isTokenUnavailableError`, `isAuthRejectedError`, `isDisposedError`, `isValidationError`, and related guards). `TokenManager` decodes JWT claims only for refresh scheduling and sanity checks — never for trust or authorization.

## Room syncer and read-state coalescer

```ts
const syncer = new RoomSyncer({
  client,
  ws: createBrowserWebSocketTransport(),
  wsUrl: "wss://messaging.example.com/v1/ws",
  conversationId: "conversation-id",
  tokens,
  cursorStore: new MemoryCursorStore(),
  cursorScope: "alice",
  onMessage: async (message: Message) => {
    await storeLocally(message);
  },
  onRedaction: async (tombstone) => {
    await replaceLocally(tombstone);
  },
  onError: (error, { terminal }) => {
    if (terminal) console.warn("room syncer stopped", error);
  },
});
await syncer.start();
await syncer.waitForSeq(10, { timeoutMs: 10000 });
```

`RoomSyncer` keeps one serialized pump: redaction healing, contiguous forward catch-up (`seq === cursor + 1`), then queued `message.redacted.v1` tombstone refetches (`after=seq-1&limit=1`). Callbacks run before cursor advance or in-place tombstone mutation. Durable cursors are saved after delivery and never rewound. `ReadSeqSyncer` coalesces monotonic read-state updates (`markRead`/`noteServerReadSeq`/`flush`/`stop`). `MessagingSession` bundles a token manager, client, and created syncers, and disposes all of them (optionally removing stored cursors) on account switch.

## Adapter contracts

### `HttpTransport`

```ts
interface HttpRequest {
  method: string;
  url: string;
  headers: Record<string, string>;
  body: string | null; // null => zero bytes AND omit Content-Type entirely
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

Reject with `TransportError(kind: "network" | "timeout" | "cancelled")` on transport/timeout/abort failures. The client never adds `Content-Type` for GET or the seven empty-body POST operations.

### `WebSocketTransport`

```ts
interface WsHandlers {
  onOpen(): void;
  onText(data: string): void;
  onNonText(): void;
  onClose(event: { code: number; reason: string; opened: boolean }): void; // guaranteed at most once
}
interface WebSocketHandle {
  send(data: string): void;
  close(code?: number, reason?: string): void;
}
interface WebSocketTransport {
  connect(url: string, handlers: WsHandlers): WebSocketHandle;
}
```

Adapters must not append query strings or send subprotocols/auth headers on the URL; the SDK sends a strict three-key `auth` frame after open. Report `opened: false` when the upgrade failed before open; map missing or zero close codes to `1006`; route binary frames to `onNonText()`.

### `CursorStore` and `Clock`

`CursorStore` has `load(key)`, `save(key, seq)`, and `remove(key)`. `WebStorageCursorStore(storage)` accepts any synchronous `StringStorage` (`getItem`/`setItem`/`removeItem`) without touching `localStorage`; keys are `msg:v1:<scope>:<conversation_id>` and an empty string stored value means `null`. `MemoryCursorStore` is provided for tests and simple hosts. Inject a deterministic `Clock` (`monotonicMs`, `wallNowMs`, `setTimer`, `clearTimer`, `random`) when testing.

## `uni-app` Android `app-plus` adapter example

The core package never touches `uni` globals. Supply thin adapters at the application boundary:

```ts
import {
  MessagingClient,
  RoomSyncer,
  WebStorageCursorStore,
  TransportError,
  createCancelSource,
  type HttpTransport,
  type WebSocketTransport,
  type WsHandlers,
  type Message,
} from "@campusly/messaging-sdk";

const uniHttp: HttpTransport = {
  request(req) {
    const source = createCancelSource();
    if (req.signal) {
      // Bridge cancellation to uni.request task.abort() once the task exists.
    }
    return new Promise((resolve, reject) => {
      const options: Record<string, unknown> = {
        url: req.url,
        method: req.method,
        header: req.headers,
        dataType: "text",
        responseType: "text",
        timeout: 15000,
        success: (res) => {
          const headers: Record<string, string> = {};
          for (const key of Object.keys(res.header || {})) {
            headers[key.toLowerCase()] = String((res.header as Record<string, unknown>)[key]);
          }
          resolve({
            status: res.statusCode,
            headers,
            body: typeof res.data === "string" ? res.data : String(res.data ?? ""),
          });
        },
        fail: (err) => reject(new TransportError("network", err)),
      };
      // Empty-body POSTs must omit data so zero bytes are sent.
      if (req.body !== null) {
        options.data = req.body;
      }
      const task = uni.request(options);
      if (req.signal) {
        req.signal.onCancel(() => {
          if (task && typeof task.abort === "function") task.abort();
        });
      }
      void source;
    });
  },
};

const uniWebSocket: WebSocketTransport = {
  connect(url, handlers: WsHandlers) {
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
        const code = typeof event.code === "number" && event.code !== 0 ? event.code : 1006;
        finish(code, typeof event.reason === "string" ? event.reason : "");
      });
    }
    return {
      send(data) {
        if (socketTask) socketTask.send({ data });
      },
      close(code, reason) {
        if (socketTask && typeof socketTask.close === "function") {
          socketTask.close({ code, reason });
        }
      },
    };
  },
};

const cursorStore = new WebStorageCursorStore({
  getItem: (key) => {
    const value = uni.getStorageSync(key);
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

Then construct `new MessagingClient({ baseUrl, http: uniHttp, tokens })` and `new RoomSyncer({ client, ws: uniWebSocket, wsUrl, conversationId, tokens, cursorStore, cursorScope, onMessage })`. Native `app-plus` requests send no `Origin` header, which the engine's exact-origin allowlists accept for non-browser clients.
