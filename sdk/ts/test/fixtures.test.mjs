import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import {
  repoRoot,
  loadSdk,
  FakeClock,
  FakeHttpTransport,
  FakeWebSocketTransport,
  makeMessage,
  flushMicrotasks,
  CONV_ID,
} from "./_test_helpers.mjs";

const FIXTURE_ROOT =
  process.env.CAMPUSLY_TS_FIXTURES_DIR !== undefined
    ? path.resolve(process.env.CAMPUSLY_TS_FIXTURES_DIR)
    : path.join(repoRoot, "tests/fixtures/v1");
const OPENAPI_PATH = path.join(repoRoot, "api/openapi.yaml");
const KNOWN_SDKS = new Set(["python", "ts"]);

function readJson(filePath) {
  return JSON.parse(fs.readFileSync(filePath, "utf8"));
}

function extractOpenApiV1OperationIds() {
  const text = fs.readFileSync(OPENAPI_PATH, "utf8");
  const lines = text.split(/\r?\n/);
  const operations = [];
  let inPaths = false;
  let currentPath = null;
  for (const line of lines) {
    if (/^paths:\s*$/.test(line)) {
      inPaths = true;
      continue;
    }
    if (!inPaths) {
      continue;
    }
    if (/^[A-Za-z]/.test(line)) {
      inPaths = false;
      currentPath = null;
      continue;
    }
    const pathMatch = /^  (\/\S*):\s*$/.exec(line);
    if (pathMatch) {
      currentPath = pathMatch[1];
      continue;
    }
    const opMatch = /^\s+operationId:\s*(\S+)\s*$/.exec(line);
    if (opMatch && currentPath !== null && currentPath.startsWith("/v1/")) {
      operations.push(opMatch[1]);
    }
  }
  return operations;
}

function validateSdkTags(node, location, tagReport) {
  if (Array.isArray(node)) {
    for (let i = 0; i < node.length; i += 1) {
      validateSdkTags(node[i], `${location}[${i}]`, tagReport);
    }
    return;
  }
  if (node === null || typeof node !== "object") {
    return;
  }
  if (Object.prototype.hasOwnProperty.call(node, "sdks")) {
    const sdks = node.sdks;
    assert.ok(Array.isArray(sdks), `${location}.sdks must be an array`);
    for (const tag of sdks) {
      assert.equal(typeof tag, "string", `${location}.sdks entries must be strings`);
      assert.ok(
        KNOWN_SDKS.has(tag),
        `${location}.sdks contains unknown SDK tag ${JSON.stringify(tag)}`,
      );
    }
    tagReport.push({ location, sdks });
  }
  for (const [key, value] of Object.entries(node)) {
    if (key === "sdks") {
      continue;
    }
    validateSdkTags(value, `${location}.${key}`, tagReport);
  }
}

function prepareVector(entry, summary) {
  assert.ok(Array.isArray(entry.sdks), `${entry.id}: missing explicit sdks array`);
  for (const tag of entry.sdks) {
    assert.ok(KNOWN_SDKS.has(tag), `${entry.id}: unknown sdk tag ${tag}`);
  }
  if (!entry.sdks.includes("ts")) {
    assert.deepEqual(
      [...entry.sdks].sort(),
      ["python"],
      `${entry.id}: only python-only fixture vectors may be skipped`,
    );
    summary.skipped.push(entry.id);
    summary.skippedPythonOnly.push(entry.id);
    return false;
  }
  summary.executed.push(entry.id);
  return true;
}

function isPlainRecord(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function pickFirst(record, keys) {
  if (!isPlainRecord(record)) {
    return undefined;
  }
  for (const key of keys) {
    if (record[key] !== undefined) {
      return record[key];
    }
  }
  return undefined;
}

function buildBodyFromArgs(operation, args) {
  if (isPlainRecord(args.input) || isPlainRecord(args.body)) {
    return isPlainRecord(args.body) ? args.body : args.input;
  }
  const out = {};
  const fieldsByOperation = {
    provisionConversation: ["kind", "visibility", "admission", "members", "client_key"],
    addMember: ["kind", "sub", "role"],
    removeMember: ["kind", "sub"],
    setMemberRole: ["kind", "sub", "role"],
    markRead: ["seq"],
    sendMessage: ["client_key", "text", "reply_to_seq", "mentions", "metadata"],
    createInvitation: ["kind", "sub", "ttl_seconds"],
  };
  const fields = fieldsByOperation[operation] ?? [];
  for (const field of fields) {
    if (args[field] !== undefined) {
      out[field] = args[field];
    }
  }
  return out;
}

function normalizeQueryArgs(args) {
  const out = {};
  for (const key of ["limit", "cursor", "kind", "admission", "after", "before"]) {
    if (args[key] !== undefined) {
      out[key] = args[key];
    }
  }
  return out;
}

function invokeClientOperation(sdk, client, operation, args) {
  const rawArgs = isPlainRecord(args) ? args : {};
  const conversationId = pickFirst(rawArgs, [
    "conversation_id",
    "conversationId",
    "id",
    "room",
    "room_id",
  ]);
  const inviteId = pickFirst(rawArgs, [
    "invite_id",
    "invitation_id",
    "inviteId",
    "invitationId",
  ]);
  const query = normalizeQueryArgs(rawArgs);
  switch (operation) {
    case "provisionConversation":
      return client.provisionConversation(buildBodyFromArgs(operation, rawArgs));
    case "listConversations":
      return client.listConversations(query);
    case "discoverConversations":
      return client.discoverConversations(query);
    case "joinOpenGroup":
      return client.joinOpenGroup(conversationId);
    case "leaveGroup":
      return client.leaveGroup(conversationId);
    case "deleteGroup":
      return client.deleteGroup(conversationId);
    case "listMembers":
      return client.listMembers(conversationId, query);
    case "addMember":
      return client.addMember(conversationId, buildBodyFromArgs(operation, rawArgs));
    case "removeMember":
      return client.removeMember(conversationId, buildBodyFromArgs(operation, rawArgs));
    case "setMemberRole":
      return client.setMemberRole(conversationId, buildBodyFromArgs(operation, rawArgs));
    case "markRead":
      return client.markRead(conversationId, rawArgs.seq);
    case "sendMessage":
      return client.sendMessage(conversationId, buildBodyFromArgs(operation, rawArgs));
    case "getHistory":
      return client.getHistory(conversationId, query);
    case "getHistoryMessages":
      return client.getHistoryMessages(conversationId, query);
    case "redactMessage":
      return client.redactMessage(conversationId, rawArgs.seq);
    case "createInvitation":
      return client.createInvitation(conversationId, buildBodyFromArgs(operation, rawArgs));
    case "listRoomInvitations":
      return client.listRoomInvitations(conversationId, query);
    case "revokeInvitation":
      return client.revokeInvitation(conversationId, inviteId);
    case "listIncomingInvitations":
      return client.listIncomingInvitations(query);
    case "acceptInvitation":
      return client.acceptInvitation(inviteId);
    case "declineInvitation":
      return client.declineInvitation(inviteId);
    default:
      throw new Error(`unsupported fixture operation ${operation}`);
  }
}

function headerValue(headers, name) {
  const lower = name.toLowerCase();
  for (const [key, value] of Object.entries(headers ?? {})) {
    if (key.toLowerCase() === lower) {
      return value;
    }
  }
  return undefined;
}

function parseQueryString(queryString) {
  if (queryString === "") {
    return [];
  }
  const out = [];
  for (const part of queryString.split("&")) {
    const index = part.indexOf("=");
    if (index < 0) {
      out.push([decodeURIComponent(part.replace(/\+/g, " ")), ""]);
    } else {
      out.push([
        decodeURIComponent(part.slice(0, index).replace(/\+/g, " ")),
        decodeURIComponent(part.slice(index + 1).replace(/\+/g, " ")),
      ]);
    }
  }
  return out;
}

function makeFixtureClient(sdk, transport, tokens) {
  return new sdk.MessagingClient({
    baseUrl: "https://api.fixture.test",
    http: transport,
    tokens,
    validateMetadata: false,
  });
}

function responseSpecFromFixture(response) {
  const headers = {};
  for (const [key, value] of Object.entries(response.headers ?? {})) {
    headers[String(key).toLowerCase()] = String(value);
  }
  return {
    status: response.status,
    headers,
    body: typeof response.body_text === "string" ? response.body_text : "",
  };
}

function assertRequestMatches(req, requestSpec, label) {
  assert.equal(req.method, requestSpec.method, `${label} method`);
  const base = "https://api.fixture.test";
  const raw = req.url.startsWith(base) ? req.url.slice(base.length) : req.url;
  const question = raw.indexOf("?");
  const pathPart = question >= 0 ? raw.slice(0, question) : raw;
  const queryPart = question >= 0 ? raw.slice(question + 1) : "";
  assert.equal(pathPart, requestSpec.path, `${label} path`);
  const expectedPairs = (requestSpec.query ?? []).map((pair) => [
    String(pair[0]),
    String(pair[1]),
  ]);
  assert.deepEqual(parseQueryString(queryPart), expectedPairs, `${label} query`);
  if (requestSpec.body === "empty") {
    assert.equal(req.body, null, `${label} empty body must be null`);
    assert.equal(
      headerValue(req.headers, "content-type"),
      undefined,
      `${label} empty body must omit Content-Type`,
    );
  } else if (isPlainRecord(requestSpec.body)) {
    assert.equal(typeof req.body, "string", `${label} JSON body must be serialized text`);
    assert.equal(
      headerValue(req.headers, "content-type"),
      "application/json",
      `${label} Content-Type`,
    );
    const parsed = JSON.parse(req.body);
    if (requestSpec.body.json !== undefined) {
      assert.deepEqual(parsed, requestSpec.body.json, `${label} JSON body`);
    }
    for (const key of requestSpec.body.absent_keys ?? []) {
      assert.equal(
        Object.prototype.hasOwnProperty.call(parsed, key),
        false,
        `${label} absent key ${key}`,
      );
    }
  }
}

function fixtureTokenFromRecord(record) {
  assert.ok(isPlainRecord(record), "provider token record must be an object");
  const header = Buffer.from(
    JSON.stringify({ alg: "EdDSA", typ: "messaging+jwt" }),
    "utf8",
  ).toString("base64url");
  const payload = Buffer.from(
    JSON.stringify({ sub: record.sub, iat: record.iat, exp: record.exp }),
    "utf8",
  ).toString("base64url");
  const signature = Buffer.from(String(record.sig), "utf8").toString("base64url");
  return `${header}.${payload}.${signature}`;
}

class FixtureHistoryServer {
  constructor(history, conversationId) {
    this.messages = new Map();
    this.httpError = null;
    this.lastSeqOverride = null;
    this.requests = [];
    this.conversationId = conversationId;
    for (const message of history ?? []) {
      this.upsert(message);
    }
  }

  upsert(message) {
    const normalized = normalizeMessage(message);
    this.messages.set(normalized.seq, normalized);
    return normalized;
  }

  redact(seq, redactedAt) {
    const existing = this.messages.get(seq);
    assert.ok(existing, `cannot redact missing server message seq ${seq}`);
    const tombstone = {
      id: existing.id,
      seq: existing.seq,
      sender: existing.sender,
      created_at: existing.created_at,
      redacted_at: redactedAt !== undefined ? redactedAt : existing.created_at,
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
    const isHistory =
      req.method === "GET" && parsed.pathname.endsWith("/messages");
    this.requests.push({
      method: req.method,
      path: parsed.pathname,
      params,
      isHistory,
    });
    if (this.httpError !== null && isHistory) {
      const error = this.httpError;
      if (error.once) {
        this.httpError = null;
      }
      return Promise.resolve({
        status: error.status,
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ error: error.code }),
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

function normalizeMessage(raw) {
  const message = Object.assign({}, raw);
  if (message.created_at === undefined) {
    message.created_at = "2026-12-15T05:00:00.000000Z";
  }
  if (message.sender === undefined) {
    message.sender = "human:alice";
  }
  if (message.id === undefined) {
    message.id = `aaaaaaaa-0000-4000-8000-${String(message.seq).padStart(12, "0")}`;
  }
  if (!("redacted_at" in message) && message.text === undefined) {
    message.text = `message ${message.seq}`;
  }
  if ("redacted_at" in message) {
    delete message.text;
  }
  return message;
}

function createFixtureClock() {
  return new FakeClock({ start: 1000000, random: 0.5 });
}

async function settleSyncer(syncer) {
  for (let round = 0; round < 100; round += 1) {
    await flushMicrotasks(20);
    await syncer.whenIdle();
    await flushMicrotasks(20);
    if (!syncer.pumpRunning) {
      return;
    }
  }
  throw new Error("settleSyncer did not reach quiescence");
}

async function runSyncTrace(sdk, trace, summary) {
  if (!prepareVector(trace, summary)) {
    return;
  }
  const clock = createFixtureClock();
  const conversationId = trace.conversation_id ?? CONV_ID;
  const server = new FixtureHistoryServer(trace.initial_history, conversationId);
  const http = new FakeHttpTransport();
  http.setHandler((req) => server.handle(req));
  const ws = new FakeWebSocketTransport();
  const tokens = Array.isArray(trace.tokens) && trace.tokens.length > 0 ? trace.tokens : ["token-a"];
  let tokenIndex = 0;
  const wsToken = () => {
    const value = tokens[Math.min(tokenIndex, tokens.length - 1)];
    tokenIndex += 1;
    return value;
  };
  const client = makeFixtureClient(sdk, http, () => "fixture-client-token");
  const delivered = [];
  const redactions = [];
  const errors = [];
  const degraded = [];
  const syncerOptions = {
    client,
    ws,
    wsUrl: "wss://edge.fixture.test/v1/ws",
    conversationId,
    tokens: wsToken,
    clock,
    cursor: trace.initial_cursor ?? 0,
    pageLimit: trace.page_limit ?? 50,
    seedMessages: trace.seed_messages ?? [],
    backoffBaseMs: 0,
    backoffMaxMs: 0,
    emptyRetryDelayMs: 0,
    onMessage: (message) => delivered.push(message.seq),
    onRedaction: (message) => redactions.push(message.seq),
    onError: (error, info) => errors.push({ error, info }),
    onDegraded: (info) => degraded.push(info.reason),
  };
  const syncer = new sdk.RoomSyncer(syncerOptions);
  const steps = trace.steps;
  assert.ok(Array.isArray(steps) && steps.length > 0, `${trace.id}: steps required`);
  for (const step of steps) {
    assert.ok(isPlainRecord(step) && typeof step.op === "string", `${trace.id}: invalid step`);
    switch (step.op) {
      case "start": {
        await syncer.start();
        break;
      }
      case "ws_open": {
        const connection = ws.connects[ws.connects.length - 1];
        assert.ok(connection, `${trace.id}: ws_open without connection`);
        connection.emitOpen();
        break;
      }
      case "ws_ready": {
        const connection = ws.connects[ws.connects.length - 1];
        assert.ok(connection, `${trace.id}: ws_ready without connection`);
        connection.emitReady();
        break;
      }
      case "ws_hint": {
        const connection = ws.connects[ws.connects.length - 1];
        assert.ok(connection, `${trace.id}: ws_hint without connection`);
        connection.emitHint(step.hint);
        break;
      }
      case "ws_close": {
        const connection = ws.connects[ws.connects.length - 1];
        assert.ok(connection, `${trace.id}: ws_close without connection`);
        connection.emitClose(step.code, step.reason ?? "", step.opened === true);
        break;
      }
      case "server_add_message": {
        server.upsert(step.message);
        break;
      }
      case "server_redact": {
        server.redact(step.seq, step.redacted_at);
        break;
      }
      case "server_set_http_error": {
        server.httpError = {
          status: step.status,
          code: step.code,
          once: step.once === true,
        };
        break;
      }
      case "server_clear_http_error": {
        server.httpError = null;
        break;
      }
      case "server_reset_last_seq": {
        server.lastSeqOverride = step.last_seq;
        break;
      }
      case "sender_ack": {
        syncer.recordSentMessage(normalizeMessage(step.message));
        break;
      }
      case "advance_ms": {
        clock.advance(step.ms);
        break;
      }
      case "settle": {
        await settleSyncer(syncer);
        break;
      }
      case "stop": {
        syncer.stop();
        break;
      }
      default:
        assert.fail(`${trace.id}: unknown sync step op ${step.op}`);
    }
    if (step.op !== "stop") {
      await settleSyncer(syncer);
    } else {
      await flushMicrotasks(10);
    }
  }

  const expect = trace.expect ?? {};
  if (expect.cursor !== undefined) {
    assert.equal(syncer.cursor, expect.cursor, `${trace.id}: cursor`);
  }
  if (expect.delivered_seqs !== undefined) {
    assert.deepEqual(delivered, expect.delivered_seqs, `${trace.id}: delivered_seqs`);
  }
  if (expect.redacted_seqs !== undefined) {
    assert.deepEqual(redactions, expect.redacted_seqs, `${trace.id}: redacted_seqs`);
  }
  if (expect.message_texts !== undefined) {
    const cached = new Map();
    for (const message of syncer.messages) {
      cached.set(String(message.seq), message.redacted_at !== undefined ? null : message.text ?? null);
    }
    for (const [seqKey, expectedText] of Object.entries(expect.message_texts)) {
      assert.equal(cached.get(seqKey), expectedText, `${trace.id}: message_texts[${seqKey}]`);
    }
  }
  const terminalError = syncer.terminalError;
  if (expect.terminal_error === null) {
    assert.equal(terminalError, null, `${trace.id}: unexpected terminal error ${terminalError}`);
  } else if (expect.terminal_error !== undefined) {
    assert.ok(terminalError, `${trace.id}: expected terminal error`);
    assert.equal(terminalError.name, expect.terminal_error.type, `${trace.id}: terminal error type`);
    let code = terminalError.code;
    if (expect.terminal_error.type === "AuthRejectedError") {
      code = "auth_rejected";
    } else if (expect.terminal_error.type === "CursorAheadError") {
      code = "cursor_ahead";
    }
    assert.equal(code, expect.terminal_error.code, `${trace.id}: terminal error code`);
  }
  if (expect.degraded_reasons !== undefined) {
    assert.deepEqual(degraded, expect.degraded_reasons, `${trace.id}: degraded_reasons`);
  }
  if (expect.ws_connects_min !== undefined) {
    assert.ok(
      ws.connects.length >= expect.ws_connects_min,
      `${trace.id}: ws connects ${ws.connects.length} < ${expect.ws_connects_min}`,
    );
  }
  if (expect.http_history_calls_max !== undefined) {
    const count = server.requests.filter((request) => request.isHistory).length;
    assert.ok(
      count <= expect.http_history_calls_max,
      `${trace.id}: history calls ${count} > ${expect.http_history_calls_max}`,
    );
  }
  if (expect.expected_ws_tokens !== undefined) {
    const wsTokens = [];
    for (const connection of ws.connects) {
      if (connection.sent.length === 0) {
        continue;
      }
      const frame = JSON.parse(connection.sent[0]);
      wsTokens.push(frame.credential);
    }
    assert.deepEqual(wsTokens, expect.expected_ws_tokens, `${trace.id}: expected_ws_tokens`);
  }
  if (Object.prototype.hasOwnProperty.call(expect, "terminal_error")) {
    if (expect.terminal_error === null) {
      assert.equal(errors.length, 0, `${trace.id}: unexpected error(s)`);
    } else {
      const terminalErrors = errors.filter((entry) => entry.info.terminal);
      assert.equal(terminalErrors.length, 1, `${trace.id}: terminal error count`);
      assert.equal(errors.length, 1, `${trace.id}: unexpected non-terminal error(s)`);
    }
  }
  syncer.stop();
}

function expectedMetadata(expect) {
  return {
    ok: expect.ok,
    canonicalJson: expect.canonical_json,
    bytes: expect.canonical_bytes,
  };
}

async function runIntegerVector(sdk, vector, summary) {
  if (!prepareVector(vector, summary)) {
    return;
  }
  const expected = vector.expect_ts;
  const transport = new FakeHttpTransport();
  transport.pushResponse({ status: 200, headers: {}, body: vector.body_text });
  const client = makeFixtureClient(sdk, transport, () => "fixture-token");
  let actual;
  let thrown = null;
  try {
    if (vector.context === "message") {
      const message = await client.sendMessage(CONV_ID, { client_key: "k", text: "hi" });
      actual = message[vector.field];
    } else if (vector.context === "history") {
      const history = await client.getHistory(CONV_ID);
      actual = history[vector.field];
    } else if (vector.context === "read_state") {
      const readState = await client.markRead(CONV_ID, 0);
      actual = readState[vector.field];
    } else if (vector.context === "inbox") {
      const inbox = await client.listConversations();
      actual = inbox.conversations[0][vector.field];
    } else if (vector.context === "hint") {
      const clock = createFixtureClock();
      const ws = new FakeWebSocketTransport();
      const hintHttp = new FakeHttpTransport();
      hintHttp.setHandler(() =>
        Promise.resolve({
          status: 200,
          headers: {},
          body: JSON.stringify({ messages: [], last_seq: 9007199254740991 }),
        }),
      );
      const hintClient = makeFixtureClient(sdk, hintHttp, () => "fixture-token");
      const errors = [];
      const syncer = new sdk.RoomSyncer({
        client: hintClient,
        ws,
        wsUrl: "wss://edge.fixture.test/v1/ws",
        conversationId: CONV_ID,
        tokens: () => "ws-token",
        clock,
        backoffBaseMs: 0,
        backoffMaxMs: 0,
        emptyRetryDelayMs: 60000,
        onError: (error) => errors.push(error),
      });
      await syncer.start();
      const connection = ws.connects[0];
      connection.emitOpen();
      connection.emitReady();
      await settleSyncer(syncer);
      connection.emitTextFrame(vector.body_text);
      await flushMicrotasks(20);
      if (expected.ok) {
        assert.equal(errors.length, 0, `${vector.id}: hint should be accepted`);
        actual = syncer.maxHintSeq;
      } else {
        assert.ok(errors.length >= 1, `${vector.id}: hint should be rejected`);
        thrown = errors[0];
      }
      syncer.stop();
    } else {
      assert.fail(`${vector.id}: unknown integer context ${vector.context}`);
    }
  } catch (error) {
    thrown = error;
  }
  if (expected.ok) {
    assert.equal(thrown, null, `${vector.id}: unexpected error ${thrown}`);
    if (expected.value !== undefined) {
      assert.equal(actual, expected.value, `${vector.id}: value`);
    }
  } else {
    assert.ok(thrown, `${vector.id}: expected error`);
    assert.ok(sdk.isProtocolError(thrown), `${vector.id}: expected ProtocolError`);
    assert.equal(thrown.code, expected.error_code, `${vector.id}: error code`);
  }
}

async function testFrames(sdk, vector, kind, summary) {
  if (!prepareVector(vector, summary)) {
    return;
  }
  const clock = createFixtureClock();
  const conversationId =
    kind === "auth"
      ? vector.conversation_id
      : kind === "hint"
        ? vector.conversation_id
        : CONV_ID;
  const http = new FakeHttpTransport();
  http.setHandler(() =>
    Promise.resolve({
      status: 200,
      headers: {},
      body: JSON.stringify({ messages: [], last_seq: 9007199254740991 }),
    }),
  );
  const ws = new FakeWebSocketTransport();
  const client = makeFixtureClient(sdk, http, () => "fixture-token");
  const errors = [];
  const redactions = [];
  const syncer = new sdk.RoomSyncer({
    client,
    ws,
    wsUrl: "wss://edge.fixture.test/v1/ws",
    conversationId,
    tokens: () => (kind === "auth" ? vector.credential : "fixture-ws-token"),
    clock,
    cursor: 0,
    backoffBaseMs: 0,
    backoffMaxMs: 0,
    emptyRetryDelayMs: 60000,
    onRedaction: (message) => redactions.push(message),
    onError: (error) => errors.push(error),
  });
  await syncer.start();
  const connection = ws.connects[0];
  connection.emitOpen();
  if (kind === "auth") {
    assert.equal(connection.sent.length, 1, `${vector.id}: auth frame count`);
    assert.equal(connection.sent[0], vector.expected_json, `${vector.id}: auth frame`);
    syncer.stop();
    return;
  }
  if (kind === "ready") {
    connection.emitTextFrame(vector.frame_text);
    await settleSyncer(syncer);
  } else {
    connection.emitReady();
    await settleSyncer(syncer);
    connection.emitTextFrame(vector.frame_text);
    await flushMicrotasks(20);
  }
  if (vector.expect.ok) {
    assert.equal(errors.length, 0, `${vector.id}: unexpected error`);
    if (kind === "ready") {
      assert.equal(syncer.readyFlag, true, `${vector.id}: ready should be accepted`);
    } else if (vector.expect.event_type !== undefined) {
      assert.equal(syncer.maxHintSeq, vector.expect.seq, `${vector.id}: hint seq accepted`);
      if (vector.expect.event_type === "message.redacted.v1") {
        assert.equal(syncer.redactionSeqs.has(vector.expect.seq), true, `${vector.id}: redaction hint queued`);
      }
    }
  } else {
    assert.ok(errors.length >= 1, `${vector.id}: expected frame rejection`);
    assert.ok(sdk.isProtocolError(errors[0]), `${vector.id}: ProtocolError expected`);
    if (kind === "ready") {
      assert.equal(syncer.readyFlag, false, `${vector.id}: ready must stay false`);
    }
  }
  syncer.stop();
  void redactions;
}

async function runFixtureCorpus(kind, sdk) {
  const manifestPath = path.join(FIXTURE_ROOT, "manifest.json");
  assert.equal(
    fs.existsSync(manifestPath),
    true,
    "tests/fixtures/v1/manifest.json is required; shared fixture tests must never silently skip",
  );
  const manifest = readJson(manifestPath);
  assert.equal(manifest.format, 1, "manifest.format");
  assert.equal(manifest.schema_version, 6, "manifest.schema_version");
  assert.equal(sdk.SCHEMA_VERSION, manifest.schema_version, "SCHEMA_VERSION matches manifest");

  const openApiOperations = extractOpenApiV1OperationIds();
  assert.equal(openApiOperations.length, 31, "OpenAPI must define exactly 31 /v1 operations");
  assert.equal(new Set(manifest.operations).size, 31, "manifest must list 31 operations");
  assert.deepEqual(
    [...manifest.operations].sort(),
    [...openApiOperations].sort(),
    "manifest operations must exactly match OpenAPI /v1 operationIds",
  );
  assert.ok(Array.isArray(manifest.files), "manifest.files must be an array");
  for (const relative of manifest.files) {
    assert.equal(
      fs.existsSync(path.join(FIXTURE_ROOT, relative)),
      true,
      `manifest file missing: ${relative}`,
    );
  }
  const actualJsonFiles = [];
  function walkJson(dir, prefix) {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const relative = prefix === "" ? entry.name : `${prefix}/${entry.name}`;
      if (entry.isDirectory()) {
        walkJson(path.join(dir, entry.name), relative);
      } else if (entry.name.endsWith(".json")) {
        actualJsonFiles.push(relative);
      }
    }
  }
  walkJson(FIXTURE_ROOT, "");
  const manifestFileSet = new Set(manifest.files);
  for (const relative of actualJsonFiles) {
    if (relative === "manifest.json") {
      continue;
    }
    assert.equal(
      manifestFileSet.has(relative),
      true,
      `fixture JSON file not listed in manifest.files: ${relative}`,
    );
  }

  const loaded = new Map();
  const tagReport = [];
  for (const relative of manifest.files) {
    const parsed = readJson(path.join(FIXTURE_ROOT, relative));
    validateSdkTags(parsed, relative, tagReport);
    loaded.set(relative, parsed);
  }
  for (const entry of tagReport) {
    for (const tag of entry.sdks) {
      assert.ok(KNOWN_SDKS.has(tag), `${entry.location} has unknown sdk tag ${tag}`);
    }
  }

  const summary = { executed: [], skipped: [], skippedPythonOnly: [] };
  const required = [
    "http/operations.json",
    "http/errors.json",
    "http/subscriptions.json",
    "http/auth_retry.json",
    "json/integers.json",
    "json/metadata.json",
    "json/text.json",
    "json/timestamps.json",
    "ws/frames.json",
    "ws/close_codes.json",
  ];
  for (const relative of required) {
    assert.ok(loaded.has(relative), `required fixture file missing from manifest: ${relative}`);
  }

  // http/operations.json
  const operationsVectors = loaded.get("http/operations.json").vectors;
  assert.ok(Array.isArray(operationsVectors), "http/operations.json vectors");
  const coveredOperations = new Set();
  for (const vector of operationsVectors) {
    const openapiOperation = vector.openapi_operation ?? vector.operation;
    coveredOperations.add(openapiOperation);
    if (!prepareVector(vector, summary)) {
      continue;
    }
    const transport = new FakeHttpTransport();
    transport.pushResponse(responseSpecFromFixture(vector.response));
    const client = makeFixtureClient(sdk, transport, () => "fixture-token");
    let actual = null;
    let thrown = null;
    try {
      actual = await invokeClientOperation(sdk, client, vector.operation, vector.args ?? {});
    } catch (error) {
      thrown = error;
    }
    assert.equal(thrown, null, `${vector.id}: unexpected error ${thrown}`);
    assertRequestMatches(transport.requests[0], vector.request, vector.id);
    const comparable = actual === undefined ? null : actual;
    assert.deepEqual(comparable, vector.result, `${vector.id}: result`);
  }
  // http/subscriptions.json (F8 python-only durable-consumer vectors): the TS
  // SDK has no subscription client methods in F8, but these vectors still
  // participate in the OpenAPI operation coverage gate.
  const subscriptionVectors = loaded.get("http/subscriptions.json").vectors;
  assert.ok(Array.isArray(subscriptionVectors), "http/subscriptions.json vectors");
  for (const vector of subscriptionVectors) {
    const openapiOperation = vector.openapi_operation ?? vector.operation;
    coveredOperations.add(openapiOperation);
    if (prepareVector(vector, summary)) {
      assert.fail(
        `${vector.id}: TS SDK has no F8 durable subscription operation handler`,
      );
    }
  }
  for (const operation of openApiOperations) {
    assert.ok(
      coveredOperations.has(operation),
      `shared HTTP fixture vectors must cover OpenAPI operation ${operation}`,
    );
  }

  // http/errors.json
  const errorVectors = loaded.get("http/errors.json").vectors;
  assert.ok(Array.isArray(errorVectors), "http/errors.json vectors");
  for (const vector of errorVectors) {
    if (!prepareVector(vector, summary)) {
      continue;
    }
    const transport = new FakeHttpTransport();
    transport.pushResponse(responseSpecFromFixture(vector.response));
    const client = makeFixtureClient(sdk, transport, () => "fixture-token");
    let thrown = null;
    try {
      await invokeClientOperation(sdk, client, vector.operation, vector.args ?? {});
    } catch (error) {
      thrown = error;
    }
    assert.ok(thrown, `${vector.id}: expected error`);
    assert.ok(sdk.isMessagingError(thrown), `${vector.id}: MessagingError expected`);
    assert.equal(thrown.status, vector.expect.status, `${vector.id}: status`);
    assert.equal(thrown.code, vector.expect.code, `${vector.id}: code`);
  }

  // http/auth_retry.json
  const authVectors = loaded.get("http/auth_retry.json").vectors;
  assert.ok(Array.isArray(authVectors), "http/auth_retry.json vectors");
  for (const vector of authVectors) {
    if (!prepareVector(vector, summary)) {
      continue;
    }
    const clock = createFixtureClock();
    const providerTokens = vector.provider_tokens;
    assert.ok(
      Array.isArray(providerTokens) && providerTokens.length > 0,
      `${vector.id}: provider_tokens required`,
    );
    let providerCalls = 0;
    const manager = new sdk.TokenManager({
      clock,
      provider: () => {
        const index = Math.min(providerCalls, providerTokens.length - 1);
        providerCalls += 1;
        return { token: fixtureTokenFromRecord(providerTokens[index]), expiresIn: 600 };
      },
    });
    const responses = vector.responses;
    assert.ok(Array.isArray(responses), `${vector.id}: responses required`);
    let responseIndex = 0;
    const transport = new FakeHttpTransport();
    transport.setHandler(() => {
      const response = responses[Math.min(responseIndex, responses.length - 1)];
      responseIndex += 1;
      const headers = {};
      for (const [key, value] of Object.entries(response.headers ?? {})) {
        headers[String(key).toLowerCase()] = String(value);
      }
      return Promise.resolve({
        status: response.status,
        headers,
        body: typeof response.body_text === "string" ? response.body_text : "",
      });
    });
    const client = makeFixtureClient(sdk, transport, manager);
    const concurrent = vector.concurrent ?? 1;
    const outcomes = [];
    try {
      if (concurrent > 1) {
        const promises = [];
        for (let i = 0; i < concurrent; i += 1) {
          promises.push(
            invokeClientOperation(sdk, client, vector.operation, vector.args ?? {}).then(
              (value) => ({ ok: true, value }),
              (error) => ({ ok: false, error }),
            ),
          );
        }
        const settled = await Promise.all(promises);
        for (const outcome of settled) {
          outcomes.push(outcome);
        }
      } else {
        try {
          const value = await invokeClientOperation(
            sdk,
            client,
            vector.operation,
            vector.args ?? {},
          );
          outcomes.push({ ok: true, value });
        } catch (error) {
          outcomes.push({ ok: false, error });
        }
      }
    } finally {
      manager.dispose();
    }
    assert.equal(
      transport.requests.length,
      vector.expect.http_calls,
      `${vector.id}: http_calls`,
    );
    assert.equal(providerCalls, vector.expect.provider_calls, `${vector.id}: provider_calls`);
    const expectedSigs = vector.expect.token_sigs;
    assert.ok(Array.isArray(expectedSigs), `${vector.id}: expect.token_sigs required`);
    const tokenToSig = new Map();
    for (const record of providerTokens) {
      tokenToSig.set(fixtureTokenFromRecord(record), String(record.sig));
    }
    const actualSigs = [];
    for (const request of transport.requests) {
      const authHeader = headerValue(request.headers, "authorization");
      assert.equal(typeof authHeader, "string", `${vector.id}: Authorization header required`);
      assert.equal(authHeader.startsWith("Bearer "), true, `${vector.id}: Bearer scheme required`);
      const bearerToken = authHeader.slice("Bearer ".length);
      const sig = tokenToSig.get(bearerToken);
      assert.notEqual(sig, undefined, `${vector.id}: unknown bearer token signature`);
      actualSigs.push(sig);
    }
    assert.deepEqual(actualSigs, expectedSigs, `${vector.id}: token_sigs`);
    if (vector.expect.identical_retry_body === true) {
      assert.ok(transport.requests.length >= 2, `${vector.id}: retry request required`);
      for (let i = 0; i + 1 < transport.requests.length; i += 1) {
        const responseStatus = responses[Math.min(i, responses.length - 1)].status;
        if (responseStatus !== 401) {
          continue;
        }
        const failed = transport.requests[i];
        const retry = transport.requests[i + 1];
        assert.equal(retry.method, failed.method, `${vector.id}: retry method`);
        assert.equal(retry.url, failed.url, `${vector.id}: retry url`);
        assert.equal(retry.body, failed.body, `${vector.id}: retry raw body must match`);
      }
    }
    if (vector.expect.ok) {
      for (const outcome of outcomes) {
        assert.equal(outcome.ok, true, `${vector.id}: unexpected error ${outcome.error}`);
      }
      if (vector.expect.result_seq !== undefined) {
        assert.equal(
          outcomes[0].value.seq,
          vector.expect.result_seq,
          `${vector.id}: result_seq`,
        );
      }
    } else {
      const failed = outcomes.find((outcome) => !outcome.ok);
      assert.ok(failed, `${vector.id}: expected failure`);
      const error = failed.error;
      if (vector.expect.error_type === "StaleTokenError") {
        assert.ok(sdk.isStaleTokenError(error), `${vector.id}: StaleTokenError`);
      } else if (vector.expect.error_type === "MessagingError") {
        assert.ok(sdk.isMessagingError(error), `${vector.id}: MessagingError`);
        if (vector.expect.status !== undefined) {
          assert.equal(error.status, vector.expect.status, `${vector.id}: error status`);
        }
        if (vector.expect.code !== undefined) {
          assert.equal(error.code, vector.expect.code, `${vector.id}: error code`);
        }
      } else if (vector.expect.error_type !== undefined) {
        assert.equal(error.name, vector.expect.error_type, `${vector.id}: error type`);
      }
    }
  }

  // json/integers.json
  const integerVectors = loaded.get("json/integers.json").vectors;
  assert.ok(Array.isArray(integerVectors), "json/integers.json vectors");
  for (const vector of integerVectors) {
    await runIntegerVector(sdk, vector, summary);
  }

  // json/metadata.json
  const metadataVectors = loaded.get("json/metadata.json").vectors;
  assert.ok(Array.isArray(metadataVectors), "json/metadata.json vectors");
  for (const vector of metadataVectors) {
    if (!prepareVector(vector, summary)) {
      continue;
    }
    const result = sdk.validateMetadataRawJson(vector.raw_json);
    const expected = expectedMetadata(vector.expect);
    assert.equal(result.ok, expected.ok, `${vector.id}: ok`);
    if (expected.ok) {
      assert.equal(result.canonicalJson, expected.canonicalJson, `${vector.id}: canonical_json`);
      assert.equal(result.byteLength, expected.bytes, `${vector.id}: canonical_bytes`);
    }
  }

  // json/text.json
  const textVectors = loaded.get("json/text.json").vectors;
  assert.ok(Array.isArray(textVectors), "json/text.json vectors");
  for (const vector of textVectors) {
    if (!prepareVector(vector, summary)) {
      continue;
    }
    let baseText;
    if (typeof vector.text === "string") {
      baseText = vector.text;
    } else if (Array.isArray(vector.code_units)) {
      baseText = String.fromCharCode(...vector.code_units);
    } else {
      assert.fail(`${vector.id}: text or code_units required`);
    }
    const text = baseText.repeat(vector.repeat ?? 1);
    const bytes = sdk.utf8ByteLength(text);
    assert.equal(bytes, vector.expect.utf8_bytes, `${vector.id}: utf8_bytes`);
    assert.equal(
      sdk.isValidMessageText(text),
      vector.expect.valid_message_text,
      `${vector.id}: valid_message_text`,
    );
  }

  // json/timestamps.json
  const timestampVectors = loaded.get("json/timestamps.json").vectors;
  assert.ok(Array.isArray(timestampVectors), "json/timestamps.json vectors");
  for (const vector of timestampVectors) {
    if (!prepareVector(vector, summary)) {
      continue;
    }
    const parsed = sdk.parseRfc3339Micros(vector.value);
    if (vector.expect.ok) {
      assert.notEqual(parsed, null, `${vector.id}: expected valid timestamp`);
      assert.equal(parsed.epochSeconds, vector.expect.epoch_seconds, `${vector.id}: epoch_seconds`);
      assert.equal(parsed.micros, vector.expect.micros, `${vector.id}: micros`);
    } else {
      assert.equal(parsed, null, `${vector.id}: expected invalid timestamp`);
    }
  }

  // ws/frames.json
  const frames = loaded.get("ws/frames.json");
  for (const vector of frames.auth_vectors) {
    await testFrames(sdk, vector, "auth", summary);
  }
  for (const vector of frames.ready_vectors) {
    await testFrames(sdk, vector, "ready", summary);
  }
  for (const vector of frames.hint_vectors) {
    await testFrames(sdk, vector, "hint", summary);
  }

  // ws/close_codes.json
  const closeVectors = loaded.get("ws/close_codes.json").vectors;
  assert.ok(Array.isArray(closeVectors), "ws/close_codes.json vectors");
  for (const vector of closeVectors) {
    if (!prepareVector(vector, summary)) {
      continue;
    }
    assert.equal(
      sdk.classifyWsClose(vector.code, vector.opened === true),
      vector.expect_ts,
      `${vector.id}: close classification`,
    );
  }

  // sync/*.json
  for (const [relative, parsed] of loaded.entries()) {
    if (!relative.startsWith("sync/")) {
      continue;
    }
    assert.ok(Array.isArray(parsed.traces), `${relative}: traces array required`);
    for (const trace of parsed.traces) {
      await runSyncTrace(sdk, trace, summary);
    }
  }

  console.log(
    `TS fixture summary (${kind}): ` +
      `executed=${summary.executed.length} skipped=${summary.skipped.length} ` +
      `skipped_python_only=${summary.skippedPythonOnly.length}`,
  );
  if (summary.skipped.length > 0) {
    console.log(`TS fixture skipped python-only ids: ${summary.skipped.join(", ")}`);
  }
  assert.equal(
    summary.skipped.length,
    summary.skippedPythonOnly.length,
    "only python-only fixture vectors may be skipped; every ts-tagged vector must execute",
  );
  assert.ok(summary.executed.length > 0, "at least one fixture must execute");
}

const requestedFixtureKind = process.env.CAMPUSLY_TS_SDK_KIND;
if (requestedFixtureKind === "esm" || requestedFixtureKind === "cjs") {
  test("shared /v1 fixture corpus (required; fails closed when absent)", async () => {
    const { sdk } = await loadSdk(requestedFixtureKind);
    await runFixtureCorpus(requestedFixtureKind, sdk);
  });
} else {
  for (const kind of ["esm", "cjs"]) {
    test(`shared /v1 fixture corpus (${kind}; required; fails closed when absent)`, async () => {
      const { sdk } = await loadSdk(kind);
      await runFixtureCorpus(kind, sdk);
    });
  }
}
