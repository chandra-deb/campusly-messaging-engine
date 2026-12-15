import assert from "node:assert/strict";
import test from "node:test";
import {
  loadSdk,
  FakeClock,
  FakeHttpTransport,
  FakeWebSocketTransport,
  makeMessage,
  makeHint,
  makeJwt,
  flushMicrotasks,
  CONV_ID,
  EVENT_A,
  EVENT_B,
  EVENT_C,
} from "./_test_helpers.mjs";

const { sdk } = await loadSdk();

function ts(offsetSeconds) {
  const seconds = Math.min(59, offsetSeconds);
  return `2026-12-04T12:00:${String(seconds).padStart(2, "0")}.000000Z`;
}

class ScriptedServer {
  constructor() {
    this.messages = new Map();
    this.httpError = null;
    this.lastSeqOverride = null;
    this.requests = [];
    this.networkError = null;
  }

  addMessage(seq, options = {}) {
    const message = makeMessage(seq, {
      created_at: options.created_at ?? ts(seq),
      redacted: options.redacted ?? false,
      text: options.text,
      sender: options.sender,
    });
    this.messages.set(seq, message);
    return message;
  }

  addNext(options = {}) {
    let max = 0;
    for (const seq of this.messages.keys()) {
      if (seq > max) {
        max = seq;
      }
    }
    return this.addMessage(max + 1, options);
  }

  redact(seq, options = {}) {
    const existing = this.messages.get(seq);
    const tombstone = {
      id: options.id ?? (existing ? existing.id : `00000000-0000-4000-8000-${String(seq).padStart(12, "0")}`),
      seq,
      sender: options.sender ?? (existing ? existing.sender : "human:alice"),
      created_at: options.created_at ?? (existing ? existing.created_at : ts(seq)),
      redacted_at: options.redacted_at ?? ts(seq),
    };
    this.messages.set(seq, tombstone);
    return tombstone;
  }

  effectiveLastSeq() {
    if (this.lastSeqOverride !== null) {
      return this.lastSeqOverride;
    }
    let max = 0;
    for (const seq of this.messages.keys()) {
      if (seq > max) {
        max = seq;
      }
    }
    return max;
  }

  handle(req) {
    const parsed = new URL(req.url);
    const params = {};
    for (const [key, value] of parsed.searchParams.entries()) {
      params[key] = value;
    }
    const record = {
      method: req.method,
      path: parsed.pathname,
      params,
      search: parsed.search,
      req,
    };
    this.requests.push(record);
    if (this.networkError !== null) {
      const error = this.networkError;
      this.networkError = null;
      return Promise.reject(error);
    }
    if (this.httpError !== null) {
      return Promise.resolve({
        status: this.httpError.status,
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ error: this.httpError.code }),
      });
    }
    const all = [...this.messages.values()].sort((a, b) => a.seq - b.seq);
    const limit = params.limit === undefined ? 50 : Number(params.limit);
    let page;
    if (params.after !== undefined) {
      page = all.filter((m) => m.seq > Number(params.after)).slice(0, limit);
    } else if (params.before !== undefined) {
      page = all.filter((m) => m.seq < Number(params.before)).slice(-limit);
    } else {
      page = all.slice(-limit);
    }
    return Promise.resolve({
      status: 200,
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: page, last_seq: this.effectiveLastSeq() }),
    });
  }
}

async function drainUntil(predicate, turns = 200) {
  for (let i = 0; i < turns; i += 1) {
    if (predicate()) {
      return;
    }
    await Promise.resolve();
  }
  throw new Error("drainUntil timed out");
}

function createHarness(options = {}) {
  const clock = options.clock ?? new FakeClock({ start: options.start ?? 1000000, random: options.random ?? 0.5 });
  const server = options.server ?? new ScriptedServer();
  const http = options.http ?? new FakeHttpTransport();
  http.setHandler((req) => server.handle(req));
  const ws = options.ws ?? new FakeWebSocketTransport();
  const tokenProvider = options.tokenProvider ?? (() => options.token ?? "ws-token");
  const clientTokens = options.clientTokens ?? tokenProvider;
  const client = new sdk.MessagingClient({
    baseUrl: "https://api.test",
    http,
    tokens: clientTokens,
  });
  const syncerOptions = Object.assign(
    {
      client,
      ws,
      wsUrl: "wss://edge.test/v1/ws",
      conversationId: CONV_ID,
      tokens: options.syncerTokens ?? tokenProvider,
      clock,
      pageLimit: 50,
      backoffBaseMs: 100,
      backoffMaxMs: 200,
      emptyRetryDelayMs: 20,
      maxEmptyRetries: 3,
    },
    options.syncerOptions ?? {},
  );
  const syncer = new sdk.RoomSyncer(syncerOptions);
  return { clock, server, http, ws, client, syncer, tokenProvider };
}

async function openAndReady(h, { expectAuth = "ws-token" } = {}) {
  await h.syncer.start();
  const conn = h.ws.connects.at(-1);
  assert.ok(conn, "expected a WebSocket connection");
  conn.emitOpen();
  if (expectAuth !== null) {
    assert.equal(conn.sent.length, 1);
    assert.deepEqual(JSON.parse(conn.sent[0]), {
      type: "auth",
      credential: expectAuth,
      conversation_id: CONV_ID,
    });
    assert.equal(
      conn.sent[0],
      `{"type":"auth","credential":"${expectAuth}","conversation_id":"${CONV_ID}"}`,
    );
  }
  conn.emitReady();
  await h.syncer.whenIdle();
  return conn;
}

test("RoomSyncer connects, authenticates, catches up contiguously and stops", async () => {
  const h = createHarness();
  const delivered = [];
  h.syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (message) => delivered.push(message),
  });
  h.server.addMessage(1);
  h.server.addMessage(2);

  await h.syncer.start();
  assert.equal(h.ws.connects.length, 1);
  assert.equal(h.ws.connects[0].url, "wss://edge.test/v1/ws");
  assert.equal(h.server.requests.length, 0, "must not fetch history before ready");
  const conn = h.ws.connects[0];
  conn.emitOpen();
  assert.equal(
    conn.sent[0],
    `{"type":"auth","credential":"ws-token","conversation_id":"${CONV_ID}"}`,
  );
  conn.emitReady();
  await h.syncer.whenIdle();

  assert.deepEqual(delivered.map((m) => m.seq), [1, 2]);
  assert.equal(h.syncer.cursor, 2);
  assert.deepEqual(h.syncer.messages.map((m) => m.seq), [1, 2]);
  assert.equal(h.server.requests.length, 1);
  assert.equal(h.server.requests[0].method, "GET");
  assert.equal(h.server.requests[0].params.limit, "50");
  assert.equal(h.server.requests[0].params.after, "0");

  // Live hint catch-up fetches new seq and duplicate event_id is ignored.
  h.server.addMessage(3);
  conn.emitHint(makeHint(3, { event_id: EVENT_A }));
  await h.syncer.whenIdle();
  assert.deepEqual(delivered.map((m) => m.seq), [1, 2, 3]);
  assert.equal(h.syncer.cursor, 3);
  const afterHintRequests = h.server.requests.length;
  conn.emitHint(makeHint(3, { event_id: EVENT_A }));
  await flushMicrotasks();
  assert.equal(h.server.requests.length, afterHintRequests);

  h.syncer.stop();
  assert.equal(conn.closed, true);
  assert.equal(h.syncer.cursor, 3);
});

test("RoomSyncer out-of-order hints and page loops catch up exactly once", async () => {
  const h = createHarness();
  const delivered = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    pageLimit: 2,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (message) => delivered.push(message.seq),
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();

  h.server.addMessage(1);
  h.server.addMessage(2);
  h.server.addMessage(3);
  h.server.addMessage(4);
  conn.emitHint(makeHint(4, { event_id: EVENT_A }));
  conn.emitHint(makeHint(2, { event_id: EVENT_B }));
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1, 2, 3, 4]);
  assert.equal(syncer.cursor, 4);
  assert.ok(h.server.requests.length >= 3);
  for (const req of h.server.requests) {
    assert.equal(req.params.limit, "2");
  }
  syncer.stop();
});

test("RoomSyncer serially delivers callbacks, guards sync reentrancy and allows async external enqueue", async () => {
  const h = createHarness();
  const delivered = [];
  let resolveFirst;
  let syncError = null;
  let catchUpError = null;
  let syncerRef = null;
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    onMessage: (message) => {
      delivered.push(message.seq);
      if (message.seq === 1) {
        try {
          syncerRef.recordSentMessage(makeMessage(2));
        } catch (error) {
          syncError = error;
        }
        try {
          syncerRef.catchUp();
        } catch (error) {
          catchUpError = error;
        }
        return new Promise((resolve) => {
          resolveFirst = resolve;
        });
      }
      return undefined;
    },
  });
  syncerRef = syncer;
  h.server.addMessage(1);
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await drainUntil(() => resolveFirst !== undefined);
  assert.deepEqual(delivered, [1]);
  assert.equal(syncer.cursor, 0, "cursor must not advance before callback completes");
  assert.ok(sdk.isReentrancyError(syncError));
  assert.ok(sdk.isReentrancyError(catchUpError));

  // External enqueue while an async callback is awaited is allowed.
  const sent2 = makeMessage(2);
  assert.equal(syncer.recordSentMessage(sent2), true);
  assert.equal(syncer.cursor, 0);

  resolveFirst();
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1, 2]);
  assert.equal(syncer.cursor, 2);
  syncer.stop();
});

test("RoomSyncer stop() prevents callbacks and advances even while async callback is pending", async () => {
  const h = createHarness();
  const delivered = [];
  let resolveFirst;
  let afterStopCalls = 0;
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    onMessage: (message) => {
      delivered.push(message.seq);
      if (message.seq === 1) {
        return new Promise((resolve) => {
          resolveFirst = resolve;
        });
      }
      return undefined;
    },
    onError: () => {
      afterStopCalls += 1;
    },
  });
  h.server.addMessage(1);
  h.server.addMessage(2);
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await drainUntil(() => resolveFirst !== undefined);
  const pendingWait = syncer.waitForSeq(2);
  const stopResult = syncer.stop();
  assert.equal(stopResult, undefined);
  assert.equal(conn.closed, true);
  await assert.rejects(() => pendingWait, (error) => sdk.isDisposedError(error));
  resolveFirst();
  await flushMicrotasks(20);
  assert.deepEqual(delivered, [1]);
  assert.equal(syncer.cursor, 0);
  assert.equal(afterStopCalls, 0);
  // Stale socket frames are dropped after stop.
  conn.emitHint(makeHint(2, { event_id: EVENT_A }));
  conn.emitReady();
  await flushMicrotasks(10);
  assert.deepEqual(delivered, [1]);
  assert.equal(afterStopCalls, 0);
});

test("RoomSyncer rolls back on callback rejection and retries after jittered backoff", async () => {
  const h = createHarness({ random: 0.5 });
  const delivered = [];
  const errors = [];
  let attempts = 0;
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    backoffBaseMs: 100,
    backoffMaxMs: 100,
    onMessage: (message) => {
      attempts += 1;
      if (attempts === 1) {
        return Promise.reject(new Error("callback failed"));
      }
      delivered.push(message.seq);
      return undefined;
    },
    onError: (error, info) => errors.push({ error, info }),
  });
  h.server.addMessage(1);
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await drainUntil(() => errors.length === 1);
  await syncer.whenIdle();
  assert.equal(attempts, 1);
  assert.equal(syncer.cursor, 0);
  assert.equal(errors[0].info.terminal, false);
  assert.equal(errors[0].error.message, "callback failed");

  h.clock.advance(74);
  await flushMicrotasks(20);
  assert.equal(attempts, 1, "must not retry before jittered backoff");
  h.clock.advance(1);
  await syncer.whenIdle();
  assert.equal(attempts, 2);
  assert.deepEqual(delivered, [1]);
  assert.equal(syncer.cursor, 1);
  assert.ok(h.server.requests.length >= 2);
  syncer.stop();
});

test("RoomSyncer fences stale socket events and reconnects", async () => {
  const h = createHarness({ random: 0.5 });
  const delivered = [];
  const onRedaction = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (m) => delivered.push(m.seq),
    onRedaction: (m) => onRedaction.push(m.seq),
  });
  const server = h.server;
  server.addMessage(1);
  await syncer.start();
  const conn1 = h.ws.connects[0];
  conn1.emitOpen();
  conn1.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1]);

  conn1.emitClose(1006, "lost", true);
  assert.equal(h.ws.connects.length, 1);
  const requestsBefore = server.requests.length;
  // Stale old-connection events after close are ignored.
  conn1.emitHint(makeHint(5, { event_id: EVENT_B }));
  await flushMicrotasks(10);
  assert.equal(server.requests.length, requestsBefore);

  // random 0.5 with equal jitter at cap 100 schedules 75ms.
  h.clock.advance(74);
  await flushMicrotasks(20);
  assert.equal(h.ws.connects.length, 1);
  h.clock.advance(1);
  await drainUntil(() => h.ws.connects.length === 2);
  const conn2 = h.ws.connects[1];
  conn2.emitOpen();
  conn2.emitReady();
  await drainUntil(() => syncer.cursor >= 1);
  await syncer.whenIdle();
  // Old socket events after reconnect are stale generations.
  conn1.emitReady();
  conn1.emitHint(makeHint(6, { event_id: EVENT_C }));
  await flushMicrotasks(10);
  assert.notEqual(conn2, conn1);
  assert.equal(syncer.cursor, 1);
  syncer.stop();
});

test("RoomSyncer persists cursors after delivery, survives cold reload and fails closed on corrupt store", async () => {
  const h = createHarness();
  const storeValues = new Map();
  const saves = [];
  const events = [];
  const storage = {
    getItem(key) {
      return storeValues.has(key) ? storeValues.get(key) : null;
    },
    setItem(key, value) {
      storeValues.set(key, value);
    },
    removeItem(key) {
      storeValues.delete(key);
    },
  };
  const store = new sdk.WebStorageCursorStore(storage);
  const key = sdk.cursorStorageKey("alice", CONV_ID);
  const delivered = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursorStore: store,
    cursorScope: "alice",
    onMessage: (message) => {
      delivered.push(message.seq);
      events.push(`callback:${message.seq}`);
    },
    onRedaction: (message) => {
      events.push(`redaction:${message.seq}`);
    },
  });
  const originalSave = store.save.bind(store);
  store.save = async (k, seq) => {
    saves.push(seq);
    events.push(`save:${seq}`);
    await originalSave(k, seq);
  };
  h.server.addMessage(1);
  h.server.addMessage(2);
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1, 2]);
  assert.equal(await store.load(key), 2);
  assert.deepEqual(saves, [1, 2]);
  assert.deepEqual(events, ["callback:1", "save:1", "callback:2", "save:2"]);

  // A redaction must never rewind stored cursor.
  conn.emitHint(makeHint(2, { event_id: EVENT_A, event_type: "message.redacted.v1" }));
  await syncer.whenIdle();
  assert.equal(await store.load(key), 2);
  assert.deepEqual(saves, [1, 2]);
  syncer.stop();

  // Cold reload with the stored cursor catches up from seq 3.
  h.server.addMessage(3);
  const delivered2 = [];
  const ws2 = new FakeWebSocketTransport();
  const syncer2 = new sdk.RoomSyncer({
    client: h.client,
    ws: ws2,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursorStore: store,
    cursorScope: "alice",
    onMessage: (m) => delivered2.push(m.seq),
  });
  await syncer2.start();
  const conn2 = ws2.connects[0];
  conn2.emitOpen();
  conn2.emitReady();
  await syncer2.whenIdle();
  assert.equal(syncer2.cursor, 3);
  assert.deepEqual(delivered2, [3]);
  assert.equal(await store.load(key), 3);
  syncer2.stop();

  // Corrupt stored cursor fails closed to 0 and reports a nonterminal error.
  storeValues.set(key, "corrupt");
  const errors = [];
  const delivered3 = [];
  const ws3 = new FakeWebSocketTransport();
  const syncer3 = new sdk.RoomSyncer({
    client: h.client,
    ws: ws3,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursorStore: store,
    cursorScope: "alice",
    onMessage: (m) => delivered3.push(m.seq),
    onError: (error, info) => errors.push({ error, info }),
  });
  await syncer3.start();
  assert.equal(errors.length, 1);
  assert.ok(sdk.isValidationError(errors[0].error));
  assert.equal(errors[0].info.terminal, false);
  assert.equal(syncer3.cursor, 0);
  const conn3 = ws3.connects[0];
  conn3.emitOpen();
  conn3.emitReady();
  await syncer3.whenIdle();
  assert.deepEqual(delivered3, [1, 2, 3]);
  syncer3.stop();
});

test("RoomSyncer cold-reload healing probes before=cursor+1, walks back and emits tombstones idempotently", async () => {
  const h = createHarness();
  h.server.addMessage(1);
  h.server.addMessage(2);
  h.server.addMessage(3);
  h.server.addMessage(4);
  h.server.addMessage(5);
  h.server.redact(2);
  h.server.redact(4);
  const redactions = [];
  const delivered = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursor: 5,
    pageLimit: 2,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (m) => delivered.push(m.seq),
    onRedaction: (m) => redactions.push(m.seq),
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();

  assert.equal(syncer.cursor, 5);
  assert.deepEqual(delivered, []);
  assert.deepEqual(redactions.sort((a, b) => a - b), [2, 4]);
  assert.equal(syncer.messages.find((m) => m.seq === 1).text, "message 1");
  assert.equal(syncer.messages.find((m) => m.seq === 2).redacted_at !== undefined, true);
  const beforeRequests = h.server.requests.filter((r) => r.params.before !== undefined);
  assert.ok(beforeRequests.length >= 2);
  assert.equal(beforeRequests[0].params.before, "6");
  assert.equal(beforeRequests[0].params.limit, "2");
  assert.equal(beforeRequests[0].search, "?limit=2&before=6");
  assert.deepEqual(
    beforeRequests.map((r) => r.params.before),
    ["6", "4", "2"],
  );

  // Reconnect healing must not re-emit already applied tombstones.
  conn.emitClose(1006, "lost", true);
  h.clock.advance(150);
  await drainUntil(() => h.ws.connects.length === 2);
  const conn2 = h.ws.connects[1];
  conn2.emitOpen();
  conn2.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(redactions.sort((a, b) => a - b), [2, 4]);
  syncer.stop();
});

test("RoomSyncer cold-reload healing detects cursor ahead terminally", async () => {
  const h = createHarness();
  h.server.addMessage(1);
  h.server.addMessage(2);
  const errors = [];
  const redactions = [];
  let resolveTerminal;
  const terminalPromise = new Promise((resolve) => {
    resolveTerminal = resolve;
  });
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursor: 5,
    onRedaction: (m) => redactions.push(m.seq),
    onError: (error, info) => {
      errors.push({ error, info });
      resolveTerminal();
    },
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await terminalPromise;
  await syncer.whenIdle();
  assert.equal(errors.length, 1);
  assert.ok(sdk.isCursorAheadError(errors[0].error));
  assert.equal(errors[0].error.cursor, 5);
  assert.equal(errors[0].error.serverLastSeq, 2);
  assert.equal(errors[0].info.terminal, true);
  assert.equal(errors[0].error.terminal, true);
  assert.deepEqual(redactions, []);
  assert.equal(syncer.cursor, 5);
  assert.equal(conn.closed, true);
  const requestCount = h.server.requests.length;
  h.clock.advance(10000);
  await flushMicrotasks(20);
  assert.equal(h.server.requests.length, requestCount);
  assert.equal(h.ws.connects.length, 1);
  await assert.rejects(() => syncer.waitForSeq(6), (error) => sdk.isCursorAheadError(error));
});

test("RoomSyncer forward response with last_seq below cursor halts with CursorAheadError", async () => {
  const h = createHarness();
  h.server.addMessage(1);
  h.server.addMessage(2);
  h.server.lastSeqOverride = 1;
  const errors = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursor: 2,
    onError: (error, info) => errors.push({ error, info }),
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await drainUntil(() => errors.length === 1);
  await syncer.whenIdle();
  assert.ok(sdk.isCursorAheadError(errors[0].error));
  assert.equal(errors[0].info.terminal, true);
  assert.equal(conn.closed, true);
});

test("RoomSyncer seedMessages heal recent cached tombstones on reconnect without rewinding cursor", async () => {
  const h = createHarness();
  h.server.addMessage(1);
  h.server.addMessage(2);
  h.server.redact(2, { redacted_at: ts(2) });
  const seeds = [makeMessage(1, { created_at: ts(1) }), makeMessage(2, { created_at: ts(2) })];
  const delivered = [];
  const redactions = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursor: 2,
    seedMessages: seeds,
    onMessage: (m) => delivered.push(m.seq),
    onRedaction: (m) => redactions.push(m.seq),
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(redactions, [2]);
  assert.deepEqual(delivered, []);
  assert.equal(syncer.cursor, 2);
  const healRequest = h.server.requests.find((r) => r.params.after !== undefined);
  assert.ok(healRequest);
  assert.equal(healRequest.params.after, "0");
  syncer.stop();
});

test("RoomSyncer opaque 1006 (opened:false) probes HTTP before reconnect backoff", async () => {
  const h = createHarness({ random: 0.5 });
  h.server.addMessage(1);
  const delivered = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (m) => delivered.push(m.seq),
  });
  await syncer.start();
  const conn1 = h.ws.connects[0];
  conn1.emitClose(1006, "", false);
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1]);
  assert.equal(syncer.cursor, 1);
  assert.equal(h.server.requests.length, 1);
  assert.equal(h.server.requests[0].params.after, "0");
  assert.equal(h.ws.connects.length, 1, "WS reconnect must wait for backoff after probe");
  h.clock.advance(74);
  await flushMicrotasks(20);
  assert.equal(h.ws.connects.length, 1);
  h.clock.advance(1);
  await drainUntil(() => h.ws.connects.length === 2);
  syncer.stop();
});

test("RoomSyncer opaque probe pages through full history pages", async () => {
  const h = createHarness({ random: 0.5 });
  h.server.addMessage(1);
  h.server.addMessage(2);
  h.server.addMessage(3);
  const delivered = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    pageLimit: 1,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (m) => delivered.push(m.seq),
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitClose(1006, "", false);
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1, 2, 3]);
  assert.equal(syncer.cursor, 3);
  assert.equal(h.server.requests.length, 4);
  assert.deepEqual(
    h.server.requests.map((r) => r.params.after),
    ["0", "1", "2", "3"],
  );
  syncer.stop();
});

test("RoomSyncer opaque probe treats HTTP 404 unavailable and 403 as terminal", async () => {
  for (const httpError of [
    { status: 404, code: "unavailable" },
    { status: 403, code: "scope_denied" },
  ]) {
    const h = createHarness();
    h.server.httpError = httpError;
    const errors = [];
    const syncer = new sdk.RoomSyncer({
      client: h.client,
      ws: h.ws,
      wsUrl: "wss://edge.test/v1/ws",
      conversationId: CONV_ID,
      tokens: () => "ws-token",
      clock: h.clock,
      onError: (error, info) => errors.push({ error, info }),
    });
    await syncer.start();
    const conn = h.ws.connects[0];
    conn.emitClose(1006, "", false);
    await drainUntil(() => errors.length === 1);
    await syncer.whenIdle();
    assert.ok(sdk.isMessagingError(errors[0].error));
    assert.equal(errors[0].error.status, httpError.status);
    assert.equal(errors[0].error.code, httpError.code);
    assert.equal(errors[0].info.terminal, true);
    assert.equal(errors[0].error.terminal, true);
    h.clock.advance(10000);
    await flushMicrotasks(20);
    assert.equal(h.ws.connects.length, 1);
    assert.equal(syncer.cursor, 0);
    syncer.stop();
  }
});

test("RoomSyncer degrades after six consecutive opaque handshake failures and keeps polling", async () => {
  const h = createHarness({ random: 0.5 });
  const degraded = [];
  const errors = [];
  const ws = h.ws;
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onDegraded: (info) => degraded.push(info),
    onError: (error, info) => errors.push({ error, info }),
  });
  await syncer.start();
  for (let failure = 1; failure <= 6; failure += 1) {
    const conn = ws.connects.at(-1);
    conn.emitClose(1006, "", false);
    await syncer.whenIdle();
    assert.equal(h.server.requests.length, failure);
    if (failure < 6) {
      assert.equal(degraded.length, 0);
    } else {
      assert.equal(degraded.length, 1);
      assert.deepEqual(degraded[0], { reason: "ws_handshake" });
    }
    // At cap 200 with random 0.5 the delay is 150ms; the 6th failure uses cap too.
    const expectedDelay = failure === 1 ? 75 : 150;
    h.clock.advance(expectedDelay - 1);
    await flushMicrotasks(20);
    assert.equal(ws.connects.length, failure);
    h.clock.advance(1);
    await drainUntil(() => ws.connects.length === failure + 1);
  }
  assert.equal(errors.length, 0);
  // Seventh consecutive opaque failure keeps polling and does not re-emit degraded.
  ws.connects.at(-1).emitClose(1006, "", false);
  await syncer.whenIdle();
  assert.equal(h.server.requests.length, 7);
  assert.equal(degraded.length, 1);
  h.clock.advance(149);
  await flushMicrotasks(20);
  assert.equal(ws.connects.length, 7);
  h.clock.advance(1);
  await drainUntil(() => ws.connects.length === 8);
  syncer.stop();
});

test("RoomSyncer 4401 stale token halts with WebSocketClosedError(staleToken)", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const sameToken = makeJwt({ payload: { sub: "alice", iat: 100, exp: 400 } });
  let tokenCalls = 0;
  const manager = new sdk.TokenManager({
    clock,
    provider: () => {
      tokenCalls += 1;
      return { token: sameToken, expiresIn: 300 };
    },
  });
  const h = createHarness({
    clock,
    tokenProvider: () => sameToken,
    syncerTokens: manager,
    clientTokens: manager,
  });
  const errors = [];
  let resolveTerminal;
  const terminal = new Promise((resolve) => {
    resolveTerminal = resolve;
  });
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: manager,
    clock,
    onError: (error, info) => {
      errors.push({ error, info });
      resolveTerminal();
    },
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();
  conn.emitClose(4401, "authentication failed", true);
  await terminal;
  await syncer.whenIdle();
  assert.equal(errors.length, 1);
  assert.ok(sdk.isWebSocketClosedError(errors[0].error));
  assert.equal(errors[0].error.code, 4401);
  assert.equal(errors[0].error.reason, "authentication failed");
  assert.equal(errors[0].error.staleToken, true);
  assert.equal(errors[0].error.terminal, true);
  assert.equal(errors[0].info.terminal, true);
  assert.equal(h.ws.connects.length, 1);
  assert.equal(tokenCalls, 2);
  manager.dispose();
});

test("RoomSyncer three consecutive distinct-token 4401 closes trip AuthRejectedError and ready resets the streak", async () => {
  const h = createHarness({ random: 0.5 });
  let tokenIndex = 0;
  const tokens = ["t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9", "t10"];
  const provider = () => tokens[tokenIndex++];
  const h2 = createHarness({ tokenProvider: provider, syncerTokens: provider, clientTokens: provider });
  const errors = [];
  let resolveTerminal;
  const terminal = new Promise((resolve) => {
    resolveTerminal = resolve;
  });
  const syncer = new sdk.RoomSyncer({
    client: h2.client,
    ws: h2.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: provider,
    clock: h2.clock,
    onError: (error, info) => {
      errors.push({ error, info });
      resolveTerminal();
    },
  });
  await syncer.start();
  // First connection opens and closes 4401 without ready.
  const c1 = h2.ws.connects[0];
  c1.emitOpen();
  assert.equal(c1.sent.length, 1);
  c1.emitClose(4401, "auth", true);
  await drainUntil(() => h2.ws.connects.length === 2);
  const c2 = h2.ws.connects[1];
  c2.emitOpen();
  c2.emitClose(4401, "auth", true);
  await drainUntil(() => h2.ws.connects.length === 3);
  const c3 = h2.ws.connects[2];
  c3.emitOpen();
  c3.emitClose(4401, "auth", true);
  await terminal;
  await syncer.whenIdle();
  assert.equal(errors.length, 1);
  assert.ok(sdk.isAuthRejectedError(errors[0].error));
  assert.equal(errors[0].error.attempts, 3);
  assert.equal(errors[0].info.terminal, true);
  assert.equal(h2.ws.connects.length, 3);
  syncer.stop();

  // Ready frame resets the consecutive 4401 streak.
  const h3 = createHarness({ tokenProvider: provider, syncerTokens: provider, clientTokens: provider });
  const errors3 = [];
  const syncer3 = new sdk.RoomSyncer({
    client: h3.client,
    ws: h3.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: provider,
    clock: h3.clock,
    onError: (error, info) => errors3.push({ error, info }),
  });
  await syncer3.start();
  const a1 = h3.ws.connects[0];
  a1.emitOpen();
  a1.emitClose(4401, "auth", true);
  await drainUntil(() => h3.ws.connects.length === 2);
  const a2 = h3.ws.connects[1];
  a2.emitOpen();
  a2.emitReady();
  await syncer3.whenIdle();
  a2.emitClose(4401, "auth", true);
  await drainUntil(() => h3.ws.connects.length === 3);
  const a3 = h3.ws.connects[2];
  a3.emitOpen();
  assert.equal(errors3.length, 0);
  syncer3.stop();
  void h;
});

test("RoomSyncer classifies the complete WebSocket close-code matrix", () => {
  const cases = [
    [1000, true, "retryable"],
    [1006, true, "retryable"],
    [1006, false, "opaque_probe"],
    [1012, true, "retryable"],
    [1002, true, "terminal"],
    [1002, false, "terminal"],
    [4401, true, "token_refresh"],
    [4401, false, "token_refresh"],
    [4403, true, "terminal"],
    [4403, false, "terminal"],
    [4408, true, "terminal"],
    [4409, true, "retryable"],
    [4429, true, "retryable"],
    [4503, true, "retryable"],
    [4503, false, "retryable"],
  ];
  for (const [code, opened, expected] of cases) {
    assert.equal(sdk.classifyWsClose(code, opened), expected, `${code}/${opened}`);
  }
});

test("RoomSyncer terminates on 4403, 4408, 1002 and protocol violations", async () => {
  for (const code of [4403, 4408, 1002]) {
    const h = createHarness();
    const errors = [];
    const syncer = new sdk.RoomSyncer({
      client: h.client,
      ws: h.ws,
      wsUrl: "wss://edge.test/v1/ws",
      conversationId: CONV_ID,
      tokens: () => "ws-token",
      clock: h.clock,
      onError: (error, info) => errors.push({ error, info }),
    });
    await syncer.start();
    const conn = h.ws.connects[0];
    conn.emitOpen();
    conn.emitReady();
    await syncer.whenIdle();
    conn.emitClose(code, "closed", true);
    await drainUntil(() => errors.length === 1);
    assert.ok(sdk.isWebSocketClosedError(errors[0].error));
    assert.equal(errors[0].error.code, code);
    assert.equal(errors[0].error.terminal, true);
    assert.equal(errors[0].info.terminal, true);
    h.clock.advance(10000);
    await flushMicrotasks(20);
    assert.equal(h.ws.connects.length, 1);
    syncer.stop();
  }

  const badFrames = [
    { frame: JSON.stringify({ type: "hint", hint: makeHint(1) }), beforeReady: true, code: "invalid_frame" },
    { frame: JSON.stringify({ type: "ready", extra: true }), beforeReady: true, code: "invalid_frame" },
    { frame: '{"type":"ready","type":"ready"}', beforeReady: true, code: "invalid_frame" },
    { frame: JSON.stringify({ type: "ready" }), beforeReady: false, code: "invalid_frame" },
    { frame: JSON.stringify({ type: "hint", hint: { ...makeHint(1), schema_version: 2 } }), beforeReady: false, code: "invalid_frame" },
    { frame: JSON.stringify({ type: "hint", hint: { ...makeHint(1), event_id: EVENT_A.toUpperCase() } }), beforeReady: false, code: "invalid_frame" },
    { frame: JSON.stringify({ type: "hint", hint: { ...makeHint(1), seq: 0 } }), beforeReady: false, code: "invalid_frame" },
    { frame: '{"type":"hint","hint":{"schema_version":1,"event_id":"' + EVENT_A + '","event_type":"message.created.v1","app":"app","conversation_id":"' + CONV_ID + '","seq":1.0,"created_at":"2026-12-04T12:00:00.000000Z"}}', beforeReady: false, code: "invalid_frame" },
    { frame: JSON.stringify({ type: "hint", hint: { ...makeHint(1), created_at: "2026-02-30T00:00:00.000000Z" } }), beforeReady: false, code: "invalid_timestamp" },
    { frame: JSON.stringify({ type: "hint", hint: { ...makeHint(1), extra: 1 } }), beforeReady: false, code: "invalid_frame" },
  ];
  for (const entry of badFrames) {
    const h = createHarness();
    const errors = [];
    const syncer = new sdk.RoomSyncer({
      client: h.client,
      ws: h.ws,
      wsUrl: "wss://edge.test/v1/ws",
      conversationId: CONV_ID,
      tokens: () => "ws-token",
      clock: h.clock,
      onError: (error, info) => errors.push({ error, info }),
    });
    await syncer.start();
    const conn = h.ws.connects[0];
    conn.emitOpen();
    if (!entry.beforeReady) {
      conn.emitReady();
      await syncer.whenIdle();
    }
    conn.emitTextFrame(entry.frame);
    await drainUntil(() => errors.length >= 1);
    assert.ok(sdk.isProtocolError(errors[0].error), entry.frame);
    assert.equal(errors[0].error.code, entry.code, entry.frame);
    assert.equal(errors[0].info.terminal, false);
    syncer.stop();
  }
});

test("RoomSyncer sender ACK supersedes/drains canonical history including tombstones", async () => {
  const h = createHarness();
  const delivered = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    onMessage: (message) => delivered.push(message),
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();

  h.server.addMessage(1);
  h.server.addMessage(2);
  h.server.redact(2);
  // Sender's local ACK for seq 2 is still a normal message.
  const localAck = makeMessage(2);
  assert.equal(syncer.recordSentMessage(localAck), true);
  await syncer.whenIdle();
  assert.deepEqual(delivered.map((m) => m.seq), [1, 2]);
  assert.equal(delivered[1].redacted_at !== undefined, true);
  assert.equal(syncer.cursor, 2);

  // Already delivered seq returns false and buffer caps at 256.
  assert.equal(syncer.recordSentMessage(makeMessage(2)), false);
  for (let seq = 3; seq <= 260; seq += 1) {
    syncer.recordSentMessage(makeMessage(seq));
  }
  assert.equal(syncer.cursor, 2);
  assert.equal(syncer.senderAcks.size, 256, "senderAcks must be bounded by the 256-entry cap");
  assert.equal(syncer.senderAcks.has(3), false, "oldest ACK evicted at cap");
  assert.equal(syncer.senderAcks.has(4), false, "excess ACK evicted at cap");
  assert.equal(syncer.senderAcks.has(5), true);
  assert.equal(syncer.senderAcks.has(260), true);
  syncer.stop();
});

test("RoomSyncer queue overflow below hint terminates with SyncGapError", async () => {
  const h = createHarness();
  const errors = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    emptyRetryDelayMs: 10,
    maxEmptyRetries: 2,
    onError: (error, info) => errors.push({ error, info }),
  });
  await syncer.start();
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();

  conn.emitHint(makeHint(3, { event_id: EVENT_A }));
  await syncer.whenIdle();
  assert.equal(syncer.cursor, 0);
  // Empty retries: delay 10ms each, total attempts maxRetries + 1.
  for (let i = 0; i < 5; i += 1) {
    h.clock.advance(10);
    await syncer.whenIdle();
    if (errors.length > 0) {
      break;
    }
  }
  await drainUntil(() => errors.length === 1);
  assert.ok(sdk.isSyncGapError(errors[0].error));
  assert.equal(errors[0].info.terminal, true);
  syncer.stop();
});

function createReadHarness(handler) {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const http = new FakeHttpTransport();
  const requests = [];
  const client = new sdk.MessagingClient({
    baseUrl: "https://api.test",
    http,
    tokens: () => "read-token",
  });
  const acks = [];
  const errors = [];
  const syncer = new sdk.ReadSeqSyncer({
    client,
    conversationId: CONV_ID,
    clock,
    debounceMs: 500,
    maxWaitMs: 2000,
    retryBaseMs: 100,
    retryMaxMs: 400,
    stopTimeoutMs: 2000,
    onAck: (state) => acks.push(state),
    onError: (error, info) => errors.push({ error, info }),
  });
  http.setHandler((req) => {
    requests.push({ req, body: req.body === null ? null : JSON.parse(req.body) });
    return handler(req, requests.length - 1);
  });
  return { clock, http, client, syncer, requests, acks, errors };
}

function echoReadState(req) {
  const body = JSON.parse(req.body);
  return Promise.resolve({
    status: 200,
    headers: {},
    body: JSON.stringify({
      read_seq: body.seq,
      last_seq: 10,
      unread_count: 10 - body.seq,
    }),
  });
}

test("ReadSeqSyncer trails debounce and honors maxWait", async () => {
  const h = createReadHarness(echoReadState);
  h.syncer.markRead(2);
  h.clock.advance(300);
  h.syncer.markRead(3);
  h.clock.advance(499);
  await flushMicrotasks(10);
  assert.equal(h.requests.length, 0);
  h.clock.advance(1);
  await drainUntil(() => h.requests.length === 1);
  await flushMicrotasks(10);
  assert.deepEqual(h.requests[0].body, { seq: 3 });
  assert.equal(h.syncer.ackedSeq, 3);
  assert.equal(h.syncer.desiredSeq, 3);
  assert.equal(h.acks.length, 1);
  assert.equal(h.acks[0].read_seq, 3);
  await h.syncer.stop();

  const m = createReadHarness(echoReadState);
  m.syncer.markRead(1);
  m.clock.advance(400);
  m.syncer.markRead(2);
  m.clock.advance(400);
  m.syncer.markRead(3);
  m.clock.advance(400);
  m.syncer.markRead(4);
  m.clock.advance(400);
  m.syncer.markRead(5);
  m.clock.advance(399);
  await flushMicrotasks(10);
  assert.equal(m.requests.length, 0);
  m.clock.advance(1);
  await drainUntil(() => m.requests.length === 1);
  await flushMicrotasks(10);
  assert.deepEqual(m.requests[0].body, { seq: 5 });
  assert.equal(m.syncer.desiredSeq, 5);
  assert.equal(m.syncer.ackedSeq, 5);
  await m.syncer.stop();
});

test("ReadSeqSyncer keeps a single in-flight POST and coalesces newer marks", async () => {
  let resolveFirst;
  let active = 0;
  let maxActive = 0;
  const h = createReadHarness((req, index) => {
    active += 1;
    if (active > maxActive) {
      maxActive = active;
    }
    const finish = (response) => {
      active -= 1;
      return response;
    };
    if (index === 0) {
      return new Promise((resolve) => {
        resolveFirst = () => resolve(finish(echoReadState(req)));
      });
    }
    return echoReadState(req).then(finish);
  });
  h.syncer.markRead(1);
  h.clock.advance(500);
  await drainUntil(() => h.requests.length === 1);
  assert.deepEqual(h.requests[0].body, { seq: 1 });
  h.syncer.markRead(2);
  h.syncer.markRead(3);
  h.clock.advance(500);
  await flushMicrotasks(10);
  assert.equal(h.requests.length, 1, "no second POST while one is in flight");
  resolveFirst();
  await drainUntil(() => h.syncer.ackedSeq === 1);
  h.clock.advance(499);
  await flushMicrotasks(10);
  assert.equal(h.requests.length, 1);
  h.clock.advance(1);
  await drainUntil(() => h.requests.length === 2);
  await flushMicrotasks(10);
  assert.deepEqual(h.requests[1].body, { seq: 3 });
  assert.equal(h.syncer.ackedSeq, 3);
  assert.equal(maxActive, 1);
  await h.syncer.stop();
});

test("ReadSeqSyncer noteServerReadSeq coalesces self-send progress", async () => {
  const h = createReadHarness(echoReadState);
  h.syncer.markRead(2);
  h.clock.advance(100);
  h.syncer.noteServerReadSeq(3);
  h.clock.advance(1000);
  await flushMicrotasks(10);
  assert.equal(h.requests.length, 0);
  assert.equal(h.syncer.ackedSeq, 3);
  assert.equal(h.syncer.desiredSeq, 3);
  h.syncer.markRead(5);
  h.clock.advance(500);
  await drainUntil(() => h.requests.length === 1);
  await flushMicrotasks(10);
  assert.deepEqual(h.requests[0].body, { seq: 5 });
  assert.equal(h.syncer.ackedSeq, 5);
  await h.syncer.stop();

  const h2 = createReadHarness(echoReadState);
  h2.syncer.markRead(5);
  h2.clock.advance(100);
  h2.syncer.noteServerReadSeq(2);
  h2.clock.advance(400);
  await drainUntil(() => h2.requests.length === 1);
  await flushMicrotasks(10);
  assert.deepEqual(h2.requests[0].body, { seq: 5 });
  await h2.syncer.stop();
});

test("ReadSeqSyncer 400 invalid_request rolls back desired and reports nonterminal error", async () => {
  const h = createReadHarness(() =>
    Promise.resolve({
      status: 400,
      headers: {},
      body: JSON.stringify({ error: "invalid_request" }),
    }),
  );
  h.syncer.markRead(2);
  await assert.rejects(
    () => h.syncer.flush(),
    (error) => sdk.isMessagingError(error) && error.status === 400 && error.code === "invalid_request",
  );
  assert.equal(h.requests.length, 1);
  assert.equal(h.syncer.desiredSeq, 0);
  assert.equal(h.syncer.ackedSeq, 0);
  assert.equal(h.errors.length, 1);
  assert.equal(h.errors[0].info.terminal, false);
  assert.ok(sdk.isMessagingError(h.errors[0].error));
  assert.equal(h.errors[0].error.status, 400);
  h.clock.advance(10000);
  await flushMicrotasks(20);
  assert.equal(h.requests.length, 1);

  let requestCount = h.requests.length;
  h.http.setHandler((req) => {
    requestCount += 1;
    return echoReadState(req);
  });
  h.syncer.markRead(1);
  await h.syncer.flush();
  assert.equal(requestCount, 2);
  assert.equal(h.syncer.ackedSeq, 1);
  await h.syncer.stop();
});

test("ReadSeqSyncer terminal 404 and 403 stop retries", async () => {
  for (const failure of [
    { status: 404, code: "unavailable" },
    { status: 403, code: "scope_denied" },
  ]) {
    const h = createReadHarness(() =>
      Promise.resolve({
        status: failure.status,
        headers: {},
        body: JSON.stringify({ error: failure.code }),
      }),
    );
    h.syncer.markRead(2);
    await assert.rejects(
      () => h.syncer.flush(),
      (error) =>
        sdk.isMessagingError(error) &&
        error.status === failure.status &&
        error.code === failure.code,
    );
    assert.equal(h.errors.length, 1);
    assert.equal(h.errors[0].info.terminal, true);
    assert.equal(h.errors[0].error.terminal, true);
    assert.equal(h.syncer.terminal, true);
    assert.ok(sdk.isMessagingError(h.syncer.terminalError));
    assert.equal(h.syncer.terminalError.status, failure.status);
    h.syncer.markRead(3);
    h.clock.advance(10000);
    await flushMicrotasks(20);
    assert.equal(h.requests.length, 1);
    await h.syncer.stop();
  }
});

test("ReadSeqSyncer retries transport, 429 and 5xx monotonically with backoff", async () => {
  let requestIndex = 0;
  const h = createReadHarness((req) => {
    requestIndex += 1;
    if (requestIndex === 1) {
      return Promise.reject(new sdk.TransportError("network", new Error("offline")));
    }
    if (requestIndex === 2) {
      return Promise.resolve({
        status: 503,
        headers: {},
        body: JSON.stringify({ error: "storage_unavailable" }),
      });
    }
    if (requestIndex === 3) {
      return Promise.resolve({
        status: 429,
        headers: {},
        body: JSON.stringify({ error: "rate_limited" }),
      });
    }
    return echoReadState(req);
  });
  h.syncer.markRead(1);
  await h.syncer.flush();
  assert.equal(h.requests.length, 1);
  assert.equal(h.errors.length, 1);
  h.clock.advance(75);
  await drainUntil(() => h.requests.length === 2);
  await flushMicrotasks(10);
  h.clock.advance(150);
  await drainUntil(() => h.requests.length === 3);
  await flushMicrotasks(10);
  h.clock.advance(300);
  await drainUntil(() => h.requests.length === 4);
  await flushMicrotasks(10);
  assert.equal(h.syncer.ackedSeq, 1);
  assert.deepEqual(h.requests.map((r) => r.body.seq), [1, 1, 1, 1]);
  assert.equal(h.errors.length, 3);
  for (const entry of h.errors) {
    assert.equal(entry.info.terminal, false);
  }
  await h.syncer.stop();
});

test("ReadSeqSyncer stop() waits up to the 2s cap for an in-flight request", async () => {
  let resolveFlight;
  let releaseResponse;
  const h = createReadHarness((req) => {
    releaseResponse = (state) =>
      Promise.resolve({
        status: 200,
        headers: {},
        body: JSON.stringify(state),
      });
    return new Promise((resolve) => {
      resolveFlight = (state) => resolve(releaseResponse(state));
    });
  });
  h.syncer.markRead(1);
  const flushPromise = h.syncer.flush();
  await drainUntil(() => h.requests.length === 1);
  let stopped = false;
  const stopPromise = h.syncer.stop();
  stopPromise.then(() => {
    stopped = true;
  });
  await flushMicrotasks(10);
  assert.equal(stopped, false);
  h.clock.advance(1999);
  await flushMicrotasks(10);
  assert.equal(stopped, false);
  h.clock.advance(1);
  await stopPromise;
  assert.equal(stopped, true);
  assert.equal(h.syncer.stopped, true);
  resolveFlight({ read_seq: 1, last_seq: 1, unread_count: 0 });
  await flushMicrotasks(10);
  assert.equal(h.acks.length, 0);
  await assert.rejects(() => flushPromise, (error) => sdk.isDisposedError(error));

  const pending = createReadHarness(echoReadState);
  pending.syncer.markRead(2);
  await pending.syncer.stop();
  assert.equal(pending.requests.length, 1);
  assert.deepEqual(pending.requests[0].body, { seq: 2 });
  assert.equal(pending.syncer.ackedSeq, 2);
  pending.clock.advance(10000);
  await flushMicrotasks(10);
  assert.equal(pending.requests.length, 1);
});

test("ReadSeqSyncer stop() flushes the pending mark bounded by stopTimeoutMs", async () => {
  const flushed = createReadHarness(echoReadState);
  flushed.syncer.markRead(7);
  await flushed.syncer.stop();
  assert.equal(flushed.requests.length, 1);
  assert.equal(flushed.requests[0].req.method, "POST");
  assert.equal(flushed.requests[0].req.url.endsWith("/read"), true);
  assert.deepEqual(flushed.requests[0].body, { seq: 7 });
  assert.equal(flushed.syncer.ackedSeq, 7);
  assert.equal(flushed.acks.length, 1);
  assert.equal(flushed.syncer.stopped, true);

  let release;
  const hung = createReadHarness(
    () =>
      new Promise((resolve) => {
        release = resolve;
      }),
  );
  hung.syncer.markRead(7);
  let stopped = false;
  const stopPromise = hung.syncer.stop().then(() => {
    stopped = true;
  });
  await flushMicrotasks(10);
  assert.equal(hung.requests.length, 1);
  assert.deepEqual(hung.requests[0].body, { seq: 7 });
  hung.clock.advance(1999);
  await flushMicrotasks(10);
  assert.equal(stopped, false);
  hung.clock.advance(1);
  await stopPromise;
  assert.equal(stopped, true);
  assert.equal(hung.syncer.stopped, true);
  release({
    status: 200,
    headers: {},
    body: JSON.stringify({ read_seq: 7, last_seq: 10, unread_count: 3 }),
  });
  await flushMicrotasks(10);
  assert.equal(hung.acks.length, 0);
});

test("MessagingSession wires token provider, client, syncers and disposes with forgetCursors", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const ws = new FakeWebSocketTransport();
  const http = new FakeHttpTransport();
  const requests = [];
  http.setHandler((req) => {
    requests.push(req);
    if (req.method === "GET") {
      return Promise.resolve({
        status: 200,
        headers: {},
        body: JSON.stringify({ messages: [], last_seq: 0 }),
      });
    }
    const body = JSON.parse(req.body);
    return Promise.resolve({
      status: 200,
      headers: {},
      body: JSON.stringify({
        read_seq: body.seq,
        last_seq: 5,
        unread_count: 5 - body.seq,
      }),
    });
  });
  const cursorStore = new sdk.MemoryCursorStore();
  const tokenString = makeJwt({
    now: 1000,
    payload: { sub: "alice", iss: "issuer", app: "app", kind: "human", scope: "history send" },
  });
  const session = new sdk.MessagingSession({
    baseUrl: "https://api.test",
    wsUrl: "wss://edge.test/v1/ws",
    http,
    ws,
    tokenProvider: async () => ({ token: tokenString, expiresIn: 300 }),
    tokenOptions: { expectedSub: "alice" },
    scope: "alice",
    cursorStore,
    clock,
  });
  assert.equal(session.disposed, false);
  assert.ok(session.tokens instanceof sdk.TokenManager);
  assert.ok(session.client instanceof sdk.MessagingClient);

  const roomSyncer = session.createRoomSyncer(CONV_ID, {
    onMessage: () => undefined,
  });
  await roomSyncer.start();
  const conn = ws.connects[0];
  conn.emitOpen();
  assert.equal(JSON.parse(conn.sent[0]).credential, tokenString);
  conn.emitReady();
  await roomSyncer.whenIdle();
  assert.equal(roomSyncer.recordSentMessage(makeMessage(1)), true);
  await roomSyncer.whenIdle();
  assert.equal(roomSyncer.cursor, 1);
  const cursorKey = sdk.cursorStorageKey("alice", CONV_ID);
  assert.equal(await cursorStore.load(cursorKey), 1);

  const readSyncer = session.createReadSeqSyncer(CONV_ID, {
    onAck: () => undefined,
  });
  readSyncer.markRead(1);
  await readSyncer.flush();
  assert.equal(readSyncer.ackedSeq, 1);
  const readRequest = requests.find((req) => req.url.endsWith("/read"));
  assert.ok(readRequest);
  assert.deepEqual(JSON.parse(readRequest.body), { seq: 1 });

  const pendingWaiter = roomSyncer.waitForSeq(9);
  await session.dispose({ forgetCursors: true });
  assert.equal(session.disposed, true);
  assert.equal(session.tokens.disposed, true);
  assert.equal(conn.closed, true);
  assert.equal(readSyncer.stopped, true);
  assert.equal(await cursorStore.load(cursorKey), null);
  await assert.rejects(() => pendingWaiter, (error) => sdk.isDisposedError(error));
  assert.throws(
    () => session.createRoomSyncer(CONV_ID),
    (error) => sdk.isDisposedError(error),
  );
  assert.throws(
    () => session.createReadSeqSyncer(CONV_ID),
    (error) => sdk.isDisposedError(error),
  );
  await session.dispose({ forgetCursors: true });
});

test("MessagingSession dispose without forgetCursors keeps stored cursors and rejects token waiters", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const http = new FakeHttpTransport();
  http.setHandler(() =>
    Promise.resolve({
      status: 200,
      headers: {},
      body: JSON.stringify({ messages: [], last_seq: 0 }),
    }),
  );
  const cursorStore = new sdk.MemoryCursorStore();
  await cursorStore.save(sdk.cursorStorageKey("bob", CONV_ID), 4);
  const tokenManager = new sdk.TokenManager({
    clock,
    provider: () => new Promise(() => undefined),
  });
  const ws = new FakeWebSocketTransport();
  const session = new sdk.MessagingSession({
    baseUrl: "https://api.test",
    wsUrl: "wss://edge.test/v1/ws",
    http,
    ws,
    tokens: tokenManager,
    scope: "bob",
    cursorStore,
    clock,
  });
  const roomSyncer = session.createRoomSyncer(CONV_ID);
  const tokenWait = tokenManager.getToken();
  const seqWait = roomSyncer.waitForSeq(1);
  await session.dispose();
  assert.equal(session.disposed, true);
  assert.equal(await cursorStore.load(sdk.cursorStorageKey("bob", CONV_ID)), 4);
  await assert.rejects(() => tokenWait, (error) => sdk.isDisposedError(error));
  await assert.rejects(() => seqWait, (error) => sdk.isDisposedError(error));
});

test("RoomSyncer redaction healing applies only the lower 35s bound for probe-delivered messages", async () => {
  const h = createHarness({ random: 0.5 });
  h.server.addMessage(1, { created_at: "2026-12-04T12:00:01.000000Z" });
  h.server.addMessage(2, { created_at: "2026-12-04T12:00:02.000000Z" });
  const delivered = [];
  const redactions = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (m) => delivered.push(m.seq),
    onRedaction: (m) => redactions.push(m.seq),
  });
  await syncer.start();
  const conn1 = h.ws.connects[0];
  conn1.emitOpen();
  conn1.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1, 2]);

  // Message delivered by the opaque-probe HTTP path more than 35s after the
  // initial disconnect anchor timestamp.
  h.server.addMessage(3, { created_at: "2026-12-04T12:01:00.000000Z" });
  conn1.emitClose(1006, "", false);
  await syncer.whenIdle();
  assert.deepEqual(delivered, [1, 2, 3]);
  assert.equal(syncer.cursor, 3);
  h.server.redact(3, { redacted_at: "2026-12-04T12:01:05.000000Z" });

  h.clock.advance(75);
  await drainUntil(() => h.ws.connects.length === 2);
  const conn2 = h.ws.connects[1];
  conn2.emitOpen();
  conn2.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(redactions, [3]);
  assert.equal(syncer.cursor, 3);
  syncer.stop();
});

test("RoomSyncer cold-reload tail probe runs on first heal even after probe-delivered messages", async () => {
  const h = createHarness({ random: 0.5 });
  h.server.addMessage(1, { created_at: "2026-12-04T12:00:01.000000Z" });
  h.server.addMessage(2, {
    created_at: "2026-12-04T12:00:02.000000Z",
    redacted: true,
  });
  h.server.addMessage(3, { created_at: "2026-12-04T12:00:10.000000Z" });
  const delivered = [];
  const redactions = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursor: 2,
    pageLimit: 50,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (m) => delivered.push(m.seq),
    onRedaction: (m) => redactions.push(m.seq),
  });
  await syncer.start();
  const conn1 = h.ws.connects[0];
  conn1.emitClose(1006, "", false);
  await syncer.whenIdle();
  assert.deepEqual(delivered, [3]);
  assert.equal(syncer.cursor, 3);

  h.clock.advance(75);
  await drainUntil(() => h.ws.connects.length === 2);
  const conn2 = h.ws.connects[1];
  conn2.emitOpen();
  conn2.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(redactions, [2]);
  const beforeRequests = h.server.requests.filter((r) => r.params.before !== undefined);
  assert.ok(beforeRequests.length >= 1);
  assert.equal(beforeRequests[0].params.before, "3");
  assert.equal(syncer.cursor, 3);
  syncer.stop();
});

test("RoomSyncer defers catchUp and recordSentMessage until the durable cursor finishes loading", async () => {
  const h = createHarness();
  h.server.addMessage(1);
  h.server.addMessage(2);
  h.server.addMessage(3);
  h.server.addMessage(4);
  h.server.addMessage(5);
  const backing = new sdk.MemoryCursorStore();
  const key = sdk.cursorStorageKey("alice", CONV_ID);
  await backing.save(key, 5);
  let releaseLoad;
  const saves = [];
  const slowStore = {
    load(k) {
      assert.equal(k, key);
      return new Promise((resolve) => {
        releaseLoad = () => resolve(backing.load(k));
      });
    },
    save(k, seq) {
      saves.push(seq);
      return backing.save(k, seq);
    },
    remove(k) {
      return backing.remove(k);
    },
  };
  const delivered = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursorStore: slowStore,
    cursorScope: "alice",
    onMessage: (m) => delivered.push(m.seq),
  });
  assert.throws(() => syncer.catchUp(), (error) => sdk.isValidationError(error));
  const startPromise = syncer.start();
  await flushMicrotasks(4);
  syncer.catchUp();
  assert.equal(syncer.recordSentMessage(makeMessage(3)), true);
  await flushMicrotasks(10);
  assert.equal(h.server.requests.length, 0, "pump must wait for cursorStore.load()");
  assert.equal(saves.length, 0);
  releaseLoad();
  await startPromise;
  const conn = h.ws.connects[0];
  conn.emitOpen();
  conn.emitReady();
  await syncer.whenIdle();
  assert.equal(syncer.cursor, 5);
  assert.equal(await backing.load(key), 5);
  assert.deepEqual(delivered, []);
  for (const saved of saves) {
    assert.ok(saved >= 5, `stored cursor must not rewind below 5 (saw ${saved})`);
  }
  syncer.stop();
});

test("RoomSyncer sender-ACK callback failure waits for jittered backoff instead of retrying immediately", async () => {
  const h = createHarness({ random: 0.5 });
  h.server.addMessage(1);
  h.server.addMessage(2);
  const delivered = [];
  const errors = [];
  let attempts = 0;
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    backoffBaseMs: 100,
    backoffMaxMs: 100,
    onMessage: (message) => {
      attempts += 1;
      if (message.seq === 2 && attempts === 2) {
        return Promise.reject(new Error("sender ack callback failed"));
      }
      delivered.push(message.seq);
    },
    onError: (error, info) => errors.push({ error, info }),
  });
  await syncer.start();
  assert.equal(syncer.recordSentMessage(makeMessage(2)), true);
  await drainUntil(() => attempts >= 2);
  await syncer.whenIdle();
  assert.equal(attempts, 2);
  assert.equal(syncer.cursor, 1);
  assert.equal(errors.length, 1);
  h.clock.advance(74);
  await flushMicrotasks(20);
  assert.equal(attempts, 2, "must not retry the sender-ACK callback before backoff");
  h.clock.advance(1);
  await drainUntil(() => syncer.cursor === 2);
  await syncer.whenIdle();
  assert.equal(attempts, 3);
  assert.deepEqual(delivered, [1, 2]);
  syncer.stop();
});

test("RoomSyncer waitForSeq and waitForRedaction honor CancelSignal and clean up timers", async () => {
  const h = createHarness();
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
  });
  const source = sdk.createCancelSource();
  const sequenceWait = syncer.waitForSeq(5, { signal: source.signal });
  const redactionSource = sdk.createCancelSource();
  const redactionWait = syncer.waitForRedaction(2, {
    signal: redactionSource.signal,
    timeoutMs: 60000,
  });
  source.cancel("stop");
  await assert.rejects(
    () => sequenceWait,
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );
  redactionSource.cancel("stop");
  await assert.rejects(
    () => redactionWait,
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );
  assert.equal(h.clock.pendingTimerCount(), 0, "cancelled waiter timers must be cleared");
  const precancelled = sdk.createCancelSource();
  precancelled.cancel("stop");
  await assert.rejects(
    () => syncer.waitForSeq(5, { signal: precancelled.signal }),
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );
  await assert.rejects(
    () => syncer.waitForRedaction(2, { signal: precancelled.signal }),
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );
  syncer.stop();
});

test("RoomSyncer cold-reload heal also heals probe-delivered messages above start cursor", async () => {
  const h = createHarness({ random: 0.5 });
  h.server.addMessage(1, { created_at: "2026-12-04T12:00:01.000000Z" });
  h.server.addMessage(2, {
    created_at: "2026-12-04T12:00:02.000000Z",
    redacted: true,
  });
  h.server.addMessage(3, { created_at: "2026-12-04T12:00:10.000000Z" });
  const delivered = [];
  const redactions = [];
  const syncer = new sdk.RoomSyncer({
    client: h.client,
    ws: h.ws,
    wsUrl: "wss://edge.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock: h.clock,
    cursor: 2,
    pageLimit: 50,
    backoffBaseMs: 100,
    backoffMaxMs: 200,
    onMessage: (m) => delivered.push(m.seq),
    onRedaction: (m) => redactions.push(m.seq),
  });
  await syncer.start();
  const conn1 = h.ws.connects[0];
  conn1.emitClose(1006, "", false);
  await syncer.whenIdle();
  assert.deepEqual(delivered, [3]);
  assert.equal(syncer.cursor, 3);

  // Redact probe-delivered seq 3 while socket is still disconnected before first ready.
  h.server.redact(3);
  h.clock.advance(75);
  await drainUntil(() => h.ws.connects.length === 2);
  const conn2 = h.ws.connects[1];
  conn2.emitOpen();
  conn2.emitReady();
  await syncer.whenIdle();
  assert.deepEqual(redactions, [2, 3]);
  const seq3 = syncer.messages.find((m) => m.seq === 3);
  assert.ok(seq3 && typeof seq3.redacted_at === "string");
  assert.equal("text" in seq3, false);
  syncer.stop();
});

test("MessagingSession.dispose() flushes pending ReadSeqSyncer marks before disposing TokenManager", async () => {
  const clock = new FakeClock();
  const readRequests = [];
  const readErrors = [];
  const http = {
    async request(req) {
      if (req.url.endsWith("/read")) {
        readRequests.push(JSON.parse(req.body));
        return {
          status: 200,
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ read_seq: 7, last_seq: 7, unread_count: 0 }),
        };
      }
      return {
        status: 200,
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ messages: [], last_seq: 0 }),
      };
    },
  };
  const ws = new FakeWebSocketTransport();
  const session = new sdk.MessagingSession({
    baseUrl: "https://api.test",
    wsUrl: "wss://edge.test/v1/ws",
    http,
    ws,
    clock,
    scope: "alice",
    cursorStore: new sdk.MemoryCursorStore(),
    tokenProvider: async () =>
      makeJwt({ sub: "alice", iat: 1000, exp: 1600, sig: "tok-dispose-flush" }),
  });
  const readSyncer = session.createReadSeqSyncer(CONV_ID, {
    debounceMs: 500,
    maxWaitMs: 2000,
    onError: (err) => readErrors.push(err),
  });
  readSyncer.markRead(7);
  await session.dispose();
  assert.deepEqual(readRequests, [{ seq: 7 }]);
  assert.equal(readSyncer.ackedSeq, 7);
  assert.equal(readErrors.length, 0);
  await assert.rejects(
    () => session.tokens.getToken(),
    (error) => sdk.isDisposedError(error),
  );
});
