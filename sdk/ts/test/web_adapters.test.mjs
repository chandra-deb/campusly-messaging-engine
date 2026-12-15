import assert from "node:assert/strict";
import test from "node:test";
import { loadSdk, flushMicrotasks } from "./_test_helpers.mjs";

const { sdk, web } = await loadSdk();

test("createFetchHttpTransport enforces fetch init contract and preserves raw text", async () => {
  const calls = [];
  const fakeFetch = async (url, init) => {
    calls.push({ url, init });
    return {
      status: 503,
      headers: {
        forEach(callback) {
          callback("text/plain", "Content-Type");
          callback("Origin", "Vary");
        },
      },
      text: async () => "raw body text\nnot json",
    };
  };
  const transport = web.createFetchHttpTransport({
    fetch: fakeFetch,
    defaultHeaders: { Origin: "https://app.example" },
    timeoutMs: 10000,
  });
  const req = {
    method: "POST",
    url: "https://api.example.test/v1/conversations",
    headers: { Authorization: "Bearer t", "Content-Type": "application/json" },
    body: '{"a":1}',
  };
  const res = await transport.request(req);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, req.url);
  const init = calls[0].init;
  assert.equal(init.method, "POST");
  assert.equal(init.credentials, "omit");
  assert.equal(init.cache, "no-store");
  assert.equal(init.redirect, "error");
  assert.equal(init.mode, "cors");
  assert.equal(init.body, '{"a":1}');
  assert.equal(init.headers.Origin, "https://app.example");
  assert.equal(init.headers.Authorization, "Bearer t");
  assert.equal(init.headers["Content-Type"], "application/json");
  assert.deepEqual(res, {
    status: 503,
    headers: { "content-type": "text/plain", vary: "Origin" },
    body: "raw body text\nnot json",
  });

  // Empty body means body undefined and no Content-Type header.
  await transport.request({
    method: "POST",
    url: "https://api.example.test/v1/conversations/c/join",
    headers: { Authorization: "Bearer t" },
    body: null,
  });
  const emptyInit = calls[1].init;
  assert.equal(Object.prototype.hasOwnProperty.call(emptyInit, "body"), true);
  assert.equal(emptyInit.body, undefined);
  assert.equal(Object.keys(emptyInit.headers).some((key) => key.toLowerCase() === "content-type"), false);

  // Case-insensitive default header override.
  const overrideCalls = [];
  const overrideTransport = web.createFetchHttpTransport({
    fetch: async (url, init) => {
      overrideCalls.push(init);
      return {
        status: 200,
        headers: { forEach: () => undefined },
        text: async () => "",
      };
    },
    defaultHeaders: { Origin: "https://a" },
    timeoutMs: 0,
  });
  await overrideTransport.request({
    method: "GET",
    url: "https://api.example.test/",
    headers: { origin: "https://b" },
    body: null,
  });
  assert.deepEqual(overrideCalls[0].headers, { origin: "https://b" });
});

test("createFetchHttpTransport wraps network errors, text errors and cancellation", async () => {
  const failingFetch = web.createFetchHttpTransport({
    fetch: async () => {
      throw new Error("offline");
    },
    timeoutMs: 0,
  });
  await assert.rejects(
    () =>
      failingFetch.request({
        method: "GET",
        url: "https://api.example.test/",
        headers: {},
        body: null,
      }),
    (error) =>
      sdk.isTransportError(error) &&
      error.kind === "network" &&
      error.cause instanceof Error,
  );

  const textFailing = web.createFetchHttpTransport({
    fetch: async () => ({
      status: 200,
      headers: { forEach: () => undefined },
      text: async () => {
        throw new Error("body stream failed");
      },
    }),
    timeoutMs: 0,
  });
  await assert.rejects(
    () =>
      textFailing.request({
        method: "GET",
        url: "https://api.example.test/",
        headers: {},
        body: null,
      }),
    (error) => sdk.isTransportError(error) && error.kind === "network",
  );

  const source = sdk.createCancelSource();
  let fetchStarted = false;
  const cancellingFetch = web.createFetchHttpTransport({
    fetch: (_url, init) => {
      fetchStarted = true;
      return new Promise((_resolve, reject) => {
        init.signal.addEventListener("abort", () => reject(new Error("aborted")));
      });
    },
    timeoutMs: 0,
  });
  const pending = cancellingFetch.request({
    method: "GET",
    url: "https://api.example.test/",
    headers: {},
    body: null,
    signal: source.signal,
  });
  await flushMicrotasks(4);
  assert.equal(fetchStarted, true);
  source.cancel("stop");
  await assert.rejects(
    () => pending,
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );

  const cancelledSource = sdk.createCancelSource();
  cancelledSource.cancel();
  let uncalled = false;
  const precancelled = web.createFetchHttpTransport({
    fetch: async () => {
      uncalled = true;
      throw new Error("must not be called");
    },
    timeoutMs: 0,
  });
  await assert.rejects(
    () =>
      precancelled.request({
        method: "GET",
        url: "https://api.example.test/",
        headers: {},
        body: null,
        signal: cancelledSource.signal,
      }),
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );
  assert.equal(uncalled, false);

  // Even a fetch implementation that ignores the abort signal is cancelled.
  const ignoredSource = sdk.createCancelSource();
  const ignoringFetch = web.createFetchHttpTransport({
    fetch: () => new Promise(() => undefined),
    timeoutMs: 0,
  });
  const ignoredPromise = ignoringFetch.request({
    method: "GET",
    url: "https://api.example.test/",
    headers: {},
    body: null,
    signal: ignoredSource.signal,
  });
  await flushMicrotasks(2);
  ignoredSource.cancel();
  await assert.rejects(
    () => ignoredPromise,
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );
});

class FakeBrowserWebSocket {
  static instances = [];

  constructor(...args) {
    this.args = args;
    this.onopen = null;
    this.onmessage = null;
    this.onerror = null;
    this.onclose = null;
    this.sent = [];
    this.closed = [];
    FakeBrowserWebSocket.instances.push(this);
  }

  send(data) {
    this.sent.push(data);
  }

  close(...args) {
    this.closed.push(args);
  }
}

test("createBrowserWebSocketTransport folds close events at most once and maps frames", () => {
  FakeBrowserWebSocket.instances = [];
  const transport = web.createBrowserWebSocketTransport({ WebSocket: FakeBrowserWebSocket });
  const events = [];
  const handle = transport.connect("wss://edge.example/v1/ws", {
    onOpen: () => events.push(["open"]),
    onText: (data) => events.push(["text", data]),
    onNonText: () => events.push(["nontext"]),
    onClose: (event) => events.push(["close", event]),
  });
  const socket = FakeBrowserWebSocket.instances[0];
  assert.equal(socket.args.length, 1, "must not pass protocols or extra arguments");
  assert.equal(socket.args[0], "wss://edge.example/v1/ws");

  socket.onopen();
  socket.onmessage({ data: '{"type":"ready"}' });
  socket.onmessage({ data: new Uint8Array([1, 2, 3]) });
  handle.send("payload");
  assert.deepEqual(socket.sent, ["payload"]);
  socket.onerror(new Error("boom"));
  socket.onclose({ code: 1000, reason: "late" });
  socket.onerror(new Error("late"));
  handle.close(1000, "bye");
  handle.close();
  assert.deepEqual(socket.closed, [[1000, "bye"], []]);
  assert.deepEqual(events, [
    ["open"],
    ["text", '{"type":"ready"}'],
    ["nontext"],
    ["close", { code: 1006, reason: "", opened: true }],
  ]);

  // Missing and zero close codes map to 1006; reason defaults to "".
  for (const closeEvent of [{}, { code: 0 }, { code: undefined, reason: 5 }, { code: 4403 }]) {
    FakeBrowserWebSocket.instances = [];
    const t = web.createBrowserWebSocketTransport({ WebSocket: FakeBrowserWebSocket });
    const seen = [];
    t.connect("wss://edge.example/v1/ws", {
      onOpen: () => undefined,
      onText: () => undefined,
      onNonText: () => undefined,
      onClose: (event) => seen.push(event),
    });
    const s = FakeBrowserWebSocket.instances[0];
    s.onclose(closeEvent);
    s.onclose({ code: 1000 });
    const expectedCode = closeEvent.code === 4403 ? 4403 : 1006;
    assert.deepEqual(seen, [{ code: expectedCode, reason: "", opened: false }]);
  }

  // onerror before open closes with opened:false and 1006.
  FakeBrowserWebSocket.instances = [];
  const t2 = web.createBrowserWebSocketTransport({ WebSocket: FakeBrowserWebSocket });
  const seen2 = [];
  t2.connect("wss://edge.example/v1/ws", {
    onOpen: () => undefined,
    onText: () => undefined,
    onNonText: () => undefined,
    onClose: (event) => seen2.push(event),
  });
  const s2 = FakeBrowserWebSocket.instances[0];
  s2.onerror(new Error("handshake failed"));
  s2.onclose({ code: 1006, reason: "redundant" });
  assert.deepEqual(seen2, [{ code: 1006, reason: "", opened: false }]);
});

test("default adapters reject cleanly when host globals are absent", async () => {
  const originalFetch = globalThis.fetch;
  const originalWebSocket = globalThis.WebSocket;
  globalThis.fetch = undefined;
  globalThis.WebSocket = undefined;
  try {
    const transport = web.createFetchHttpTransport({ timeoutMs: 0 });
    await assert.rejects(
      () =>
        transport.request({
          method: "GET",
          url: "https://api.example.test/",
          headers: {},
          body: null,
        }),
      (error) => sdk.isTransportError(error) && error.kind === "network",
    );
    const wsTransport = web.createBrowserWebSocketTransport();
    assert.throws(
      () =>
        wsTransport.connect("wss://edge.example/v1/ws", {
          onOpen: () => undefined,
          onText: () => undefined,
          onNonText: () => undefined,
          onClose: () => undefined,
        }),
      (error) => sdk.isTransportError(error) && error.kind === "network",
    );
  } finally {
    globalThis.fetch = originalFetch;
    globalThis.WebSocket = originalWebSocket;
  }
});

test("fromAbortSignal bridges cancellation and createCryptoClientKey matches key shape", async () => {
  const listeners = new Set();
  const fakeSignal = {
    aborted: false,
    reason: undefined,
    addEventListener(type, listener) {
      if (type === "abort") {
        listeners.add(listener);
      }
    },
    removeEventListener(type, listener) {
      if (type === "abort") {
        listeners.delete(listener);
      }
    },
  };
  const signal = web.fromAbortSignal(fakeSignal);
  assert.equal(signal.cancelled, false);
  let calls = 0;
  signal.onCancel(() => {
    calls += 1;
  });
  fakeSignal.aborted = true;
  fakeSignal.reason = "why";
  for (const listener of listeners) {
    listener();
  }
  assert.equal(signal.cancelled, true);
  assert.equal(signal.reason, "why");
  assert.equal(calls, 1);
  let late = 0;
  signal.onCancel(() => {
    late += 1;
  });
  assert.equal(late, 1);

  const already = web.fromAbortSignal({ aborted: true, reason: "pre" });
  assert.equal(already.cancelled, true);
  assert.equal(already.reason, "pre");

  const key = await web.createCryptoClientKey("k1");
  assert.equal(typeof key, "string");
  assert.match(key, /^[A-Za-z0-9._-]{1,128}$/);
  assert.equal(key.startsWith("k1-"), true);
  const key2 = await web.createCryptoClientKey();
  assert.notEqual(key, key2);
  assert.match(key2, /^[A-Za-z0-9._-]{1,128}$/);
  const longKey = await web.createCryptoClientKey("x".repeat(300));
  assert.equal(longKey.length <= 128, true);
  assert.match(longKey, /^[A-Za-z0-9._-]{1,128}$/);
});
