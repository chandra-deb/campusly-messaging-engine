import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import vm from "node:vm";
import {
  repoRoot,
  FakeClock,
  FakeHttpTransport,
  FakeWebSocketTransport,
  makeJwt,
  makeMessage,
  CONV_ID,
  flushMicrotasks,
} from "./_test_helpers.mjs";

function loadCjsInStrippedVm() {
  const context = vm.createContext({});
  const bannedGlobals = [
    "window",
    "document",
    "navigator",
    "localStorage",
    "sessionStorage",
    "URL",
    "URLSearchParams",
    "TextEncoder",
    "TextDecoder",
    "atob",
    "btoa",
    "AbortController",
    "structuredClone",
    "Buffer",
    "process",
    "fetch",
    "WebSocket",
    "setTimeout",
    "clearTimeout",
  ];
  vm.runInContext(
    `
    for (const name of ${JSON.stringify(bannedGlobals)}) {
      try { delete this[name]; } catch {}
      try { this[name] = undefined; } catch {}
    }
    try { delete String.prototype.replaceAll; } catch {}
    `,
    context,
  );
  for (const name of bannedGlobals) {
    assert.equal(vm.runInContext(`typeof ${name}`, context), "undefined", `global ${name}`);
  }
  assert.equal(
    vm.runInContext("typeof String.prototype.replaceAll", context),
    "undefined",
    "String.prototype.replaceAll must be deleted",
  );

  const root = path.join(repoRoot, "sdk/ts/dist/cjs");
  const cache = new Map();
  function loadFile(relative) {
    const normalized = path.posix.normalize(relative);
    if (cache.has(normalized)) {
      return cache.get(normalized);
    }
    const full = path.join(root, normalized);
    const source = fs.readFileSync(full, "utf8");
    const mod = { exports: {} };
    cache.set(normalized, mod.exports);
    const localRequire = (specifier) => {
      if (!specifier.startsWith("./") || !specifier.endsWith(".js")) {
        throw new Error(`sandbox core must only require relative .js modules: ${specifier}`);
      }
      const target = path.posix.join(path.posix.dirname(normalized), specifier);
      return loadFile(target);
    };
    const fn = vm.compileFunction(source, ["exports", "require", "module", "__filename", "__dirname"], {
      parsingContext: context,
      filename: normalized,
    });
    fn(mod.exports, localRequire, mod, normalized, path.posix.dirname(normalized));
    cache.set(normalized, mod.exports);
    return mod.exports;
  }
  const sdk = loadFile("index.js");
  return { context, sdk };
}

test("compiled core SDK runs inside a stripped Android app-plus style V8 VM", async () => {
  const { sdk } = loadCjsInStrippedVm();

  // Primitives
  const metadata = sdk.validateMetadata({ b: 1, a: "x" });
  assert.equal(metadata.ok, true);
  assert.equal(metadata.canonicalJson, '{"a":"x","b":1}');
  assert.equal(metadata.byteLength, 15);
  assert.equal(sdk.validateMetadata({ bad: 1.5 }).ok, false);
  const parsed = sdk.parseRfc3339Micros("2026-12-04T12:00:00.123456Z");
  assert.equal(parsed.epochSeconds, Date.UTC(2026, 11, 4, 12, 0, 0) / 1000);
  assert.equal(parsed.micros, 123456);
  assert.equal(sdk.parseRfc3339Micros("2026-02-30T00:00:00.000000Z"), null);
  assert.equal(sdk.utf8ByteLength("😀\uD800"), 7);

  const jwtValue = makeJwt({ payload: { sub: "alice", app: "app", iss: "issuer" } });
  const claims = sdk.decodeUntrustedJwtClaims(jwtValue);
  assert.equal(claims.sub, "alice");
  assert.equal(claims.payload.sub, "alice");
  assert.throws(
    () => sdk.decodeUntrustedJwtClaims("bad"),
    (error) => sdk.isTokenShapeError(error),
  );

  // TokenManager
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const manager = new sdk.TokenManager({
    clock,
    expectedSub: "alice",
    provider: () => ({ token: jwtValue, expiresIn: 300 }),
  });
  assert.equal(await manager.getToken(), jwtValue);
  assert.equal(manager.invalidate(jwtValue), true);
  assert.equal(manager.isRejected(jwtValue), true);
  const providerClient = new sdk.MessagingClient({
    baseUrl: "https://api.example.test",
    http: {
      request: () =>
        Promise.resolve({
          status: 200,
          headers: {},
          body: JSON.stringify({ conversations: [] }),
        }),
    },
    tokens: () => jwtValue,
  });
  const inbox = await providerClient.listConversations({ limit: 2 });
  assert.equal(inbox.conversations.length, 0);

  // RoomSyncer
  const http = new FakeHttpTransport();
  let history = [makeMessage(1)];
  http.setHandler((req) => {
    const url = new URL(req.url);
    if (url.pathname.endsWith("/messages") && req.method === "GET") {
      const after = url.searchParams.get("after");
      const page = history.filter((m) => after === null || m.seq > Number(after));
      return Promise.resolve({
        status: 200,
        headers: {},
        body: JSON.stringify({ messages: page, last_seq: history.length }),
      });
    }
    const body = req.body === null ? {} : JSON.parse(req.body);
    return Promise.resolve({
      status: 200,
      headers: {},
      body: JSON.stringify({
        read_seq: body.seq,
        last_seq: 1,
        unread_count: body.seq === undefined ? 0 : 1 - body.seq,
      }),
    });
  });
  const ws = new FakeWebSocketTransport();
  const client = new sdk.MessagingClient({
    baseUrl: "https://api.example.test",
    http,
    tokens: () => "ws-token",
  });
  const delivered = [];
  const roomSyncer = new sdk.RoomSyncer({
    client,
    ws,
    wsUrl: "wss://edge.example.test/v1/ws",
    conversationId: CONV_ID,
    tokens: () => "ws-token",
    clock,
    onMessage: (message) => {
      delivered.push(message.seq);
    },
  });
  await roomSyncer.start();
  const conn = ws.connects[0];
  conn.emitOpen();
  assert.equal(conn.sent[0], `{"type":"auth","credential":"ws-token","conversation_id":"${CONV_ID}"}`);
  conn.emitReady();
  await roomSyncer.whenIdle();
  assert.equal(roomSyncer.cursor, 1);
  assert.equal(delivered.length, 1);
  roomSyncer.stop();

  // ReadSeqSyncer
  const acked = [];
  const readSyncer = new sdk.ReadSeqSyncer({
    client,
    conversationId: CONV_ID,
    clock,
    onAck: (state) => acked.push(state.read_seq),
  });
  readSyncer.markRead(1);
  await readSyncer.flush();
  assert.equal(readSyncer.ackedSeq, 1);
  assert.equal(readSyncer.desiredSeq, 1);
  assert.equal(acked.length, 1);
  await readSyncer.stop();

  manager.dispose();
  await flushMicrotasks(2);
});
