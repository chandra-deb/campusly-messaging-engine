import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
export const repoRoot = path.resolve(here, "../../..");

export async function loadSdk(kind) {
  const requested = kind ?? (process.env.CAMPUSLY_TS_SDK_KIND || "esm");
  if (requested === "esm") {
    const indexUrl = pathToFileURL(path.join(repoRoot, "sdk/ts/dist/esm/index.js")).href;
    const webUrl = pathToFileURL(path.join(repoRoot, "sdk/ts/dist/esm/web.js")).href;
    return {
      kind: "esm",
      sdk: await import(indexUrl),
      web: await import(webUrl),
    };
  }
  if (requested === "cjs") {
    const require = createRequire(import.meta.url);
    return {
      kind: "cjs",
      sdk: require(path.join(repoRoot, "sdk/ts/dist/cjs/index.js")),
      web: require(path.join(repoRoot, "sdk/ts/dist/cjs/web.js")),
    };
  }
  throw new Error(`unknown SDK module kind: ${requested}`);
}

export async function flushMicrotasks(turns = 8) {
  for (let i = 0; i < turns; i += 1) {
    await Promise.resolve();
  }
}

export class FakeClock {
  constructor(options = {}) {
    this.now = options.start ?? 1000000;
    this.monotonic = this.now;
    this.wall = options.wall ?? 1760000000000;
    this.randomValue = options.random ?? 0.5;
    this.randomSequence = options.randomSequence ? [...options.randomSequence] : null;
    this.nextTimerId = 1;
    this.timers = new Map();
  }

  monotonicMs() {
    return this.monotonic;
  }

  wallNowMs() {
    return this.wall;
  }

  setTimer(callback, ms) {
    const id = this.nextTimerId;
    this.nextTimerId += 1;
    const delay = typeof ms === "number" && ms > 0 ? ms : 0;
    this.timers.set(id, {
      id,
      callback,
      due: this.monotonic + delay,
      order: id,
    });
    return id;
  }

  clearTimer(handle) {
    this.timers.delete(handle);
  }

  random() {
    if (this.randomSequence !== null && this.randomSequence.length > 0) {
      return this.randomSequence.shift();
    }
    return this.randomValue;
  }

  advance(ms) {
    const target = this.monotonic + ms;
    let guard = 0;
    while (true) {
      let next = null;
      for (const timer of this.timers.values()) {
        if (timer.due > target) {
          continue;
        }
        if (
          next === null ||
          timer.due < next.due ||
          (timer.due === next.due && timer.order < next.order)
        ) {
          next = timer;
        }
      }
      if (next === null) {
        break;
      }
      guard += 1;
      if (guard > 10000) {
        throw new Error("FakeClock.advance loop guard tripped");
      }
      this.timers.delete(next.id);
      const delta = Math.max(0, next.due - this.monotonic);
      this.monotonic = next.due;
      this.wall += delta;
      this.now = this.monotonic;
      next.callback();
    }
    const remaining = target - this.monotonic;
    this.monotonic = target;
    this.wall += remaining;
    this.now = this.monotonic;
  }

  pendingTimerCount() {
    return this.timers.size;
  }
}

export function makeJwt(options = {}) {
  const now = options.now ?? 1000;
  const header = Object.assign(
    { alg: "EdDSA", typ: "messaging+jwt", kid: "k1" },
    options.header ?? {},
  );
  const payload = Object.assign(
    {
      sub: "alice",
      iat: now,
      exp: now + (options.lifetimeSeconds ?? 300),
      iss: "issuer",
      app: "app",
      kind: "human",
      scope: "history send",
    },
    options.payload ?? {},
  );
  const encode = (value) =>
    Buffer.from(typeof value === "string" ? value : JSON.stringify(value), "utf8").toString(
      "base64url",
    );
  const headerText = options.headerText ?? encode(header);
  const payloadText = options.payloadText ?? encode(payload);
  const signature =
    options.signature ??
    Buffer.from(options.signatureBytes ?? new Uint8Array(64).fill(7)).toString("base64url");
  return `${headerText}.${payloadText}.${signature}`;
}

export class FakeHttpTransport {
  constructor() {
    this.requests = [];
    this.queue = [];
    this.handler = null;
  }

  pushResponse(response) {
    this.queue.push({ type: "response", response });
  }

  pushError(error) {
    this.queue.push({ type: "error", error });
  }

  setHandler(handler) {
    this.handler = handler;
  }

  request(req) {
    this.requests.push(req);
    if (this.handler !== null) {
      return Promise.resolve().then(() => this.handler(req));
    }
    if (this.queue.length === 0) {
      return Promise.reject(new Error("FakeHttpTransport queue is empty"));
    }
    const next = this.queue.shift();
    if (next.type === "error") {
      return Promise.reject(next.error);
    }
    return Promise.resolve(next.response);
  }
}

export function jsonResponse(status, value, headers = {}) {
  return {
    status,
    headers: Object.assign({ "content-type": "application/json" }, headers),
    body: JSON.stringify(value),
  };
}

export class FakeWebSocketTransport {
  constructor() {
    this.connects = [];
    this.connectError = null;
  }

  connect(url, handlers) {
    if (this.connectError !== null) {
      throw this.connectError;
    }
    const connection = new FakeWebSocketConnection(url, handlers);
    this.connects.push(connection);
    return connection;
  }
}

export class FakeWebSocketConnection {
  constructor(url, handlers) {
    this.url = url;
    this.handlers = handlers;
    this.sent = [];
    this.closed = false;
    this.closeCalls = [];
    this.binary = false;
  }

  send(data) {
    this.sent.push(data);
  }

  close(code, reason) {
    this.closed = true;
    this.closeCalls.push({ code, reason });
  }

  emitOpen() {
    this.handlers.onOpen();
  }

  emitReady() {
    this.handlers.onText(JSON.stringify({ type: "ready" }));
  }

  emitTextFrame(data) {
    this.handlers.onText(data);
  }

  emitHint(hint) {
    this.handlers.onText(JSON.stringify({ type: "hint", hint: hint }));
  }

  emitNonText() {
    this.handlers.onNonText();
  }

  emitClose(code, reason = "", opened = true) {
    this.handlers.onClose({ code, reason, opened });
  }
}

export const CONV_ID = "11111111-1111-4111-8111-111111111111";
export const EVENT_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
export const EVENT_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
export const EVENT_C = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";

export function makeMessage(seq, options = {}) {
  const base = {
    id: `00000000-0000-4000-8000-${String(seq).padStart(12, "0")}`,
    seq,
    sender: options.sender ?? "human:alice",
    created_at:
      options.created_at ??
      `2026-12-04T12:00:${String(Math.min(59, seq)).padStart(2, "0")}.000000Z`,
  };
  if (options.redacted) {
    return Object.assign(base, { redacted_at: options.redacted_at ?? base.created_at });
  }
  const message = Object.assign(base, { text: options.text ?? `message ${seq}` });
  if (options.reply_to_seq !== undefined) {
    message.reply_to_seq = options.reply_to_seq;
  }
  if (options.mentions !== undefined) {
    message.mentions = options.mentions;
  }
  if (options.metadata !== undefined) {
    message.metadata = options.metadata;
  }
  return message;
}

export function makeHint(seq, options = {}) {
  return {
    schema_version: 1,
    event_id: options.event_id ?? EVENT_A,
    event_type: options.event_type ?? "message.created.v1",
    app: options.app ?? "app",
    conversation_id: options.conversation_id ?? CONV_ID,
    seq,
    created_at: options.created_at ?? "2026-12-04T12:00:00.000000Z",
  };
}
