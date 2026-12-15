// Live verification against a disposable api/worker/edge stack.
// Node >= 22, zero external npm dependencies.

import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import {
  SCHEMA_VERSION,
  MessagingSession,
  MessagingClient,
  TokenManager,
  MemoryCursorStore,
  cursorStorageKey,
  newClientKey,
  isMessagingError,
  isWebSocketClosedError,
  isStaleTokenError,
} from "../dist/esm/index.js";
import {
  createFetchHttpTransport,
  createBrowserWebSocketTransport,
  createCryptoClientKey,
} from "../dist/esm/web.js";

function requiredEnv(name) {
  const value = process.env[name];
  assert.ok(value, `missing required environment variable ${name}`);
  return value;
}

const API_URL = requiredEnv("LIVE_API_URL").replace(/\/+$/, "");
const WS_URL = requiredEnv("LIVE_WS_URL");
const ALLOWED_ORIGIN = requiredEnv("LIVE_ALLOWED_ORIGIN");
const DISALLOWED_ORIGIN = requiredEnv("LIVE_DISALLOWED_ORIGIN");
const APP_ID = requiredEnv("LIVE_APP_ID");
const ISSUER = requiredEnv("LIVE_ISSUER");
const SIGNING_KEY_FILE = requiredEnv("LIVE_SIGNING_KEY_FILE");

function resolveKeyId() {
  if (process.env.LIVE_KEY_ID) {
    return process.env.LIVE_KEY_ID;
  }
  if (process.env.LIVE_PUBLIC_KEYS_FILE) {
    const encoded = JSON.parse(fs.readFileSync(process.env.LIVE_PUBLIC_KEYS_FILE, "utf8"));
    const kids = Object.keys(encoded);
    if (kids.length >= 1) {
      return kids[0];
    }
  }
  return "dev-1";
}

const KEY_ID = resolveKeyId();
const RUN_NONCE = crypto.randomBytes(4).toString("hex");

// cmd/devissuer writes signing.key as a raw 64-byte Ed25519 private key
// (seed || public key). Also accept raw 32-byte seeds, base64, and PEM.
const PKCS8_ED25519_PREFIX = Buffer.from("302e020100300506032b657004220420", "hex");

function loadSigningKey(file) {
  const bytes = fs.readFileSync(file);
  const text = bytes.toString("utf8").trim();
  if (text.startsWith("-----BEGIN")) {
    return crypto.createPrivateKey(text);
  }
  let raw = bytes;
  if (bytes.length !== 32 && bytes.length !== 64) {
    const compact = text.replace(/\s+/g, "");
    if (/^[A-Za-z0-9+/]+={0,2}$/.test(compact)) {
      const decoded = Buffer.from(compact, "base64");
      if (decoded.length === 32 || decoded.length === 64) {
        raw = decoded;
      }
    }
  }
  if (raw.length === 64) {
    raw = raw.subarray(0, 32);
  }
  if (raw.length !== 32) {
    throw new Error(`unsupported Ed25519 private key encoding in ${file}`);
  }
  const der = Buffer.concat([PKCS8_ED25519_PREFIX, raw]);
  return crypto.createPrivateKey({ key: der, format: "der", type: "pkcs8" });
}

const SIGNING_KEY = loadSigningKey(SIGNING_KEY_FILE);

function base64url(value) {
  return Buffer.from(value)
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

function mintToken({
  kind,
  sub,
  scope,
  kid = KEY_ID,
  ttlSeconds = 300,
  app = APP_ID,
  issuer = ISSUER,
}) {
  const iat = Math.floor(Date.now() / 1000);
  const header = { alg: "EdDSA", typ: "messaging+jwt", kid };
  const payload = {
    iss: issuer,
    sub,
    aud: ["campusly-messaging-v1"],
    iat,
    exp: iat + ttlSeconds,
    app,
    kind,
    scope,
  };
  const signingInput = `${base64url(Buffer.from(JSON.stringify(header), "utf8"))}.${base64url(Buffer.from(JSON.stringify(payload), "utf8"))}`;
  const signature = crypto.sign(null, Buffer.from(signingInput, "utf8"), SIGNING_KEY);
  return `${signingInput}.${base64url(signature)}`;
}

const SCOPES = {
  adapter:
    "provision join send history leave discover members:write members:read invites:write invites:read conversations:delete",
  alice:
    "join send history leave discover members:read invites:write invites:read conversations:delete",
  bob: "join send history leave discover members:read invites:read",
  charlie: "join send history leave discover members:read invites:read",
};

const CLIENT_KEY_RE = /^[A-Za-z0-9._-]{1,128}$/;

const sessions = [];

function createCountingWsTransport() {
  const base = createBrowserWebSocketTransport();
  const tracker = {
    connects: 0,
    transport: {
      connect(url, handlers) {
        tracker.connects += 1;
        return base.connect(url, handlers);
      },
    },
  };
  return tracker;
}

function makeSession({ sub, tokenProvider, cursorScope }) {
  const cursorStore = new MemoryCursorStore();
  const wsTracker = createCountingWsTransport();
  const scope = cursorScope ?? `live_${sub}`;
  const session = new MessagingSession({
    baseUrl: API_URL,
    wsUrl: WS_URL,
    http: createFetchHttpTransport({
      defaultHeaders: { Origin: ALLOWED_ORIGIN },
      timeoutMs: 15000,
    }),
    ws: wsTracker.transport,
    tokenProvider,
    scope,
    cursorStore,
    tokenOptions: {},
  });
  const entry = { session, cursorStore, wsTracker, scope };
  sessions.push(entry);
  return entry;
}

function sessionFor(kind, sub, scopes) {
  return makeSession({
    sub,
    tokenProvider: () => mintToken({ kind, sub, scope: scopes }),
  });
}

function varyTokens(response) {
  const raw = response.headers.get("vary") ?? "";
  return raw
    .split(",")
    .map((part) => part.trim().toLowerCase())
    .filter(Boolean);
}

function assertAllowedCors(response, label) {
  const allowOrigin = response.headers.get("access-control-allow-origin");
  assert.equal(allowOrigin, ALLOWED_ORIGIN, `${label}: exact Access-Control-Allow-Origin`);
  assert.notEqual(allowOrigin, "*", `${label}: wildcard is forbidden`);
  assert.equal(
    response.headers.get("access-control-allow-credentials"),
    null,
    `${label}: Access-Control-Allow-Credentials must be absent`,
  );
  assert.ok(varyTokens(response).includes("origin"), `${label}: Vary must include Origin`);
}

function assertNoCorsHeaders(response, label) {
  for (const [name] of response.headers) {
    assert.ok(
      !name.toLowerCase().startsWith("access-control-"),
      `${label}: unexpected CORS header ${name}`,
    );
  }
}

async function verifyHttpCors() {
  const adapterToken = mintToken({
    kind: "service",
    sub: "adapter",
    scope: SCOPES.adapter,
  });
  const authHeaders = {
    Authorization: `Bearer ${adapterToken}`,
    Origin: ALLOWED_ORIGIN,
  };

  const preflight = await fetch(`${API_URL}/v1/conversations`, {
    method: "OPTIONS",
    headers: {
      Origin: ALLOWED_ORIGIN,
      "Access-Control-Request-Method": "POST",
      "Access-Control-Request-Headers": "Authorization, Content-Type",
    },
    signal: AbortSignal.timeout(15000),
  });
  assert.equal(preflight.status, 204);
  assert.equal(preflight.headers.get("access-control-allow-origin"), ALLOWED_ORIGIN);
  assert.equal(preflight.headers.get("access-control-allow-methods"), "GET, POST");
  assert.equal(
    preflight.headers.get("access-control-allow-headers"),
    "Authorization, Content-Type, Accept",
  );
  assert.equal(preflight.headers.get("access-control-max-age"), "600");
  assert.equal(preflight.headers.get("access-control-allow-credentials"), null);
  const preflightVary = varyTokens(preflight);
  for (const token of ["origin", "access-control-request-method", "access-control-request-headers"]) {
    assert.ok(preflightVary.includes(token), `preflight Vary must include ${token}`);
  }

  const listResponse = await fetch(`${API_URL}/v1/conversations`, {
    headers: authHeaders,
    signal: AbortSignal.timeout(15000),
  });
  assert.equal(listResponse.status, 200);
  assertAllowedCors(listResponse, "allowed Origin on 2xx");
  await listResponse.text();

  const missingId = crypto.randomUUID();
  const errorResponse = await fetch(`${API_URL}/v1/conversations/${missingId}/messages`, {
    headers: authHeaders,
    signal: AbortSignal.timeout(15000),
  });
  assert.equal(errorResponse.status, 404);
  assertAllowedCors(errorResponse, "allowed Origin on 4xx");
  assert.deepEqual(await errorResponse.json(), { error: "unavailable" });

  const disallowedResponse = await fetch(`${API_URL}/v1/conversations`, {
    headers: {
      Authorization: `Bearer ${adapterToken}`,
      Origin: DISALLOWED_ORIGIN,
    },
    signal: AbortSignal.timeout(15000),
  });
  assert.equal(disallowedResponse.status, 403);
  assert.deepEqual(await disallowedResponse.json(), { error: "forbidden" });
  assert.equal(disallowedResponse.headers.get("access-control-allow-origin"), null);
  assertNoCorsHeaders(disallowedResponse, "disallowed Origin");

  const opsResponse = await fetch(`${API_URL}/healthz`, {
    headers: { Origin: ALLOWED_ORIGIN },
    signal: AbortSignal.timeout(15000),
  });
  assert.equal(opsResponse.status, 403);
  assert.deepEqual(await opsResponse.json(), { error: "forbidden" });
  assert.equal(opsResponse.headers.get("access-control-allow-origin"), null);
  assertNoCorsHeaders(opsResponse, "ops route with present Origin");
}

function maskedCloseFrame(code = 1000) {
  const payload = Buffer.alloc(2);
  payload.writeUInt16BE(code, 0);
  const mask = crypto.randomBytes(4);
  const masked = Buffer.from(payload);
  for (let i = 0; i < masked.length; i += 1) {
    masked[i] ^= mask[i % 4];
  }
  return Buffer.concat([Buffer.from([0x88, 0x80 | masked.length]), mask, masked]);
}

function rawWebSocketUpgrade(origin) {
  return new Promise((resolve, reject) => {
    const target = new URL(WS_URL);
    assert.equal(target.protocol, "ws:", "LIVE_WS_URL must use ws://");
    const headers = {
      Connection: "Upgrade",
      Upgrade: "websocket",
      "Sec-WebSocket-Version": "13",
      "Sec-WebSocket-Key": crypto.randomBytes(16).toString("base64"),
    };
    if (origin !== undefined) {
      headers.Origin = origin;
    }
    const request = http.request(
      {
        hostname: target.hostname,
        port: Number(target.port || 80),
        path: `${target.pathname}${target.search}`,
        method: "GET",
        headers,
        timeout: 15000,
      },
      undefined,
    );
    let settled = false;
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      fn(value);
    };
    request.on("upgrade", (response, socket) => {
      const result = {
        status: response.statusCode,
        headers: response.headers,
        upgraded: true,
      };
      socket.on("error", () => {});
      socket.write(maskedCloseFrame(1000));
      socket.end();
      socket.unref();
      finish(resolve, result);
    });
    request.on("response", (response) => {
      const chunks = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("end", () => {
        finish(resolve, {
          status: response.statusCode,
          headers: response.headers,
          bodyText: Buffer.concat(chunks).toString("utf8"),
          upgraded: false,
        });
      });
      response.on("error", (error) => finish(reject, error));
    });
    request.on("timeout", () => {
      request.destroy(new Error("raw WebSocket upgrade probe timed out"));
    });
    request.on("error", (error) => {
      if (settled) return;
      finish(reject, error);
    });
    request.end();
  });
}

async function verifyWebSocketOrigin() {
  const disallowed = await rawWebSocketUpgrade(DISALLOWED_ORIGIN);
  assert.equal(disallowed.upgraded, false);
  assert.equal(disallowed.status, 403);
  assert.deepEqual(JSON.parse(disallowed.bodyText), { error: "forbidden" });

  const allowed = await rawWebSocketUpgrade(ALLOWED_ORIGIN);
  assert.equal(allowed.upgraded, true);
  assert.equal(allowed.status, 101);
  assert.ok(
    String(allowed.headers.upgrade ?? "").toLowerCase() === "websocket",
    "upgrade response must select websocket",
  );
  assert.ok(
    String(allowed.headers.connection ?? "").toLowerCase().includes("upgrade"),
    "upgrade response must keep Connection: Upgrade",
  );
}

function withTimeout(promise, timeoutMs, label) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`${label} timed out after ${timeoutMs}ms`));
    }, timeoutMs);
  });
  return Promise.race([Promise.resolve(promise), timeout]).finally(() => {
    clearTimeout(timer);
  });
}

function createSeqWaiter() {
  const seen = new Map();
  const waiters = new Map();
  return {
    record(message) {
      seen.set(message.seq, message);
      const pending = waiters.get(message.seq);
      if (pending) {
        waiters.delete(message.seq);
        pending(message);
      }
    },
    wait(seq, timeoutMs, label) {
      if (seen.has(seq)) {
        return Promise.resolve(seen.get(seq));
      }
      return withTimeout(
        new Promise((resolve) => {
          waiters.set(seq, resolve);
        }),
        timeoutMs,
        label,
      );
    },
    all() {
      return Array.from(seen.values());
    },
  };
}

function createRevocationWatcher() {
  let resolveMatch;
  const match = new Promise((resolve) => {
    resolveMatch = resolve;
  });
  const events = [];
  function onError(error, info) {
    const entry = { error, info };
    events.push(entry);
    if (isWebSocketClosedError(error) && error.code === 4403) {
      resolveMatch(entry);
    }
  }
  return { onError, match, events };
}

async function verifySdkLifecycle() {
  const serviceHandle = sessionFor("service", "adapter", SCOPES.adapter);
  const aliceHandle = sessionFor("human", "alice", SCOPES.alice);
  const bobHandle = sessionFor("human", "bob", SCOPES.bob);
  const charlieHandle = sessionFor("human", "charlie", SCOPES.charlie);

  const serviceSession = serviceHandle.session;
  const aliceSession = aliceHandle.session;
  const bobSession = bobHandle.session;
  const charlieSession = charlieHandle.session;

  const provisionKey = newClientKey();
  assert.match(provisionKey, CLIENT_KEY_RE);
  const provisionInput = {
    kind: "group",
    visibility: "public",
    admission: "open",
    members: [{ kind: "human", sub: "alice" }],
    client_key: provisionKey,
  };
  const created = await serviceSession.client.provisionConversation(provisionInput);
  assert.equal(typeof created.id, "string");
  const roomId = created.id;
  const replayed = await serviceSession.client.provisionConversation({
    kind: "group",
    visibility: "public",
    admission: "open",
    members: [{ kind: "human", sub: "alice" }],
    client_key: provisionKey,
  });
  assert.equal(replayed.id, roomId, "keyed group provisioning replay must return same ID");

  await serviceSession.client.addMember(roomId, {
    kind: "human",
    sub: "bob",
    role: "member",
  });
  await serviceSession.client.setMemberRole(roomId, {
    kind: "human",
    sub: "alice",
    role: "manager",
  });
  const membersPage = await serviceSession.client.listMembers(roomId, { limit: 50 });
  assert.ok(Array.isArray(membersPage.members));
  const membersByPrincipal = new Map(
    membersPage.members.map((member) => [member.principal, member.role]),
  );
  assert.equal(membersByPrincipal.get("human:alice"), "manager");
  assert.equal(membersByPrincipal.get("human:bob"), "member");

  const invitation = await serviceSession.client.createInvitation(roomId, {
    kind: "human",
    sub: "charlie",
  });
  assert.equal(invitation.status, "pending");
  assert.equal(invitation.invitee, "human:charlie");
  const roomInvitations = await serviceSession.client.listRoomInvitations(roomId);
  assert.ok(roomInvitations.invitations.some((row) => row.id === invitation.id));
  const incomingInvitations = await charlieSession.client.listIncomingInvitations();
  assert.ok(incomingInvitations.invitations.some((row) => row.id === invitation.id));
  const accepted = await charlieSession.client.acceptInvitation(invitation.id);
  assert.equal(accepted.status, "accepted");
  assert.ok(typeof accepted.resolved_at === "string");

  console.log(
    "PASS SDK provisioning (idempotent client_key), membership roles, and invitation acceptance",
  );

  const aliceMessageWaiter = createSeqWaiter();
  const aliceRedactionWaiter = createSeqWaiter();
  const bobMessageWaiter = createSeqWaiter();
  const charlieMessageWaiter = createSeqWaiter();
  const charlieWatcher = createRevocationWatcher();
  const unexpectedErrors = [];

  const aliceSyncer = aliceSession.createRoomSyncer(roomId, {
    pageLimit: 50,
    onMessage: (message) => {
      aliceMessageWaiter.record(message);
    },
    onRedaction: (tombstone) => {
      aliceRedactionWaiter.record(tombstone);
    },
    onError: (error, info) => {
      unexpectedErrors.push({ who: "alice", error, info });
    },
  });
  const bobSyncer = bobSession.createRoomSyncer(roomId, {
    pageLimit: 50,
    onMessage: (message) => {
      bobMessageWaiter.record(message);
    },
    onError: (error, info) => {
      unexpectedErrors.push({ who: "bob", error, info });
    },
  });
  const charlieSyncer = charlieSession.createRoomSyncer(roomId, {
    pageLimit: 50,
    onMessage: (message) => {
      charlieMessageWaiter.record(message);
    },
    onError: charlieWatcher.onError,
  });

  await Promise.all([
    aliceSyncer.start(),
    bobSyncer.start(),
    charlieSyncer.start(),
  ]);
  assert.equal(aliceHandle.wsTracker.connects, 1);
  assert.equal(bobHandle.wsTracker.connects, 1);
  assert.equal(charlieHandle.wsTracker.connects, 1);

  const message1Key = createCryptoClientKey();
  assert.match(message1Key, CLIENT_KEY_RE);
  const metadata = { source: "live-verify", attempt: 1, nested: { flag: true } };
  const message1 = await aliceSession.client.sendMessage(roomId, {
    client_key: message1Key,
    text: "live verification message one",
    mentions: [{ kind: "human", sub: "bob" }],
    metadata,
  });
  assert.equal(message1.seq, 1);
  assert.equal(message1.sender, "human:alice");
  assert.equal(message1.text, "live verification message one");
  assert.deepEqual(message1.mentions, ["human:bob"]);
  assert.deepEqual(message1.metadata, metadata);
  aliceSyncer.recordSentMessage(message1);

  // Strictly require onMessage callback delivery (no fallback to syncer.messages).
  const bobFirst = await bobMessageWaiter.wait(1, 20000, "Bob onMessage seq 1");
  await bobSyncer.waitForSeq(1, { timeoutMs: 20000 });
  assert.deepEqual(bobFirst.metadata, metadata);
  assert.deepEqual(bobFirst.mentions, ["human:bob"]);
  assert.equal(bobSyncer.cursor, 1);
  const charlieFirst = await charlieMessageWaiter.wait(1, 20000, "Charlie onMessage seq 1");
  assert.equal(charlieFirst.seq, 1);
  await charlieSyncer.waitForSeq(1, { timeoutMs: 20000 });

  const message2 = await bobSession.client.sendMessage(roomId, {
    client_key: newClientKey(),
    text: "live verification reply two",
    reply_to_seq: 1,
  });
  assert.equal(message2.seq, 2);
  assert.equal(message2.reply_to_seq, 1);
  assert.equal(message2.sender, "human:bob");
  bobSyncer.recordSentMessage(message2);

  const aliceSecond = await aliceMessageWaiter.wait(2, 20000, "Alice onMessage seq 2");
  await aliceSyncer.waitForSeq(2, { timeoutMs: 20000 });
  assert.equal(aliceSecond.reply_to_seq, 1);
  assert.equal(aliceSecond.text, "live verification reply two");
  assert.equal(aliceSyncer.cursor, 2);
  const charlieSecond = await charlieMessageWaiter.wait(2, 20000, "Charlie onMessage seq 2");
  assert.equal(charlieSecond.seq, 2);
  await charlieSyncer.waitForSeq(2, { timeoutMs: 20000 });

  console.log("PASS SDK RoomSyncer live message.created.v1 (metadata, mentions, reply)");

  const redacted = await bobSession.client.redactMessage(roomId, 2);
  assert.equal(redacted.seq, 2);
  assert.equal(redacted.sender, "human:bob");
  assert.ok(typeof redacted.redacted_at === "string");
  assert.equal("text" in redacted, false);
  assert.equal(redacted.text, undefined);
  // Strictly require onRedaction callback delivery (no fallback to syncer.messages).
  const aliceTombstone = await aliceRedactionWaiter.wait(2, 20000, "Alice onRedaction seq 2");
  await aliceSyncer.waitForRedaction(2, { timeoutMs: 20000 });
  assert.equal(aliceTombstone.seq, 2);
  assert.ok(typeof aliceTombstone.redacted_at === "string");
  assert.equal("text" in aliceTombstone, false);
  assert.equal("metadata" in aliceTombstone, false);
  assert.equal("mentions" in aliceTombstone, false);
  assert.equal(aliceSyncer.cursor, 2, "redaction must not rewind or advance cursor");

  console.log("PASS SDK RoomSyncer live message.redacted.v1 tombstone without cursor rewind");

  // Exercise ReadSeqSyncer on Charlie (who sent neither seq 1 nor seq 2), so
  // read_seq genuinely advances from 0 -> 2 and unread_count drops from 2 -> 0.
  const charlieInboxBefore = await charlieSession.client.listConversations({ limit: 50 });
  const charlieBefore = charlieInboxBefore.conversations.find((row) => row.id === roomId);
  assert.ok(charlieBefore, "Charlie inbox must include the group before markRead");
  assert.equal(charlieBefore.last_seq, 2);
  assert.equal(charlieBefore.read_seq, 0);
  assert.equal(charlieBefore.unread_count, 2);

  const charlieAcks = [];
  const charlieReadErrors = [];
  const charlieReadSyncer = charlieSession.createReadSeqSyncer(roomId, {
    debounceMs: 20,
    maxWaitMs: 100,
    onAck: (state) => {
      charlieAcks.push(state);
    },
    onError: (error) => {
      charlieReadErrors.push(error);
    },
  });
  charlieReadSyncer.markRead(2);
  assert.equal(charlieReadSyncer.desiredSeq, 2);
  const flushedState = await charlieReadSyncer.flush();
  assert.deepEqual(flushedState, { read_seq: 2, last_seq: 2, unread_count: 0 });
  assert.equal(charlieReadSyncer.ackedSeq, 2);
  assert.equal(charlieReadErrors.length, 0);
  assert.equal(charlieAcks.length, 1);
  assert.deepEqual(charlieAcks[0], { read_seq: 2, last_seq: 2, unread_count: 0 });

  const charlieInboxAfter = await charlieSession.client.listConversations({ limit: 50 });
  const charlieAfter = charlieInboxAfter.conversations.find((row) => row.id === roomId);
  assert.ok(charlieAfter, "Charlie inbox must include the group after markRead");
  assert.equal(charlieAfter.last_seq, 2);
  assert.equal(charlieAfter.read_seq, 2);
  assert.equal(charlieAfter.unread_count, 0);
  assert.ok(charlieAfter.last_message, "inbox must include the last message");
  assert.equal(charlieAfter.last_message.seq, 2);
  assert.ok(typeof charlieAfter.last_message.redacted_at === "string");
  assert.equal("text" in charlieAfter.last_message, false);
  await charlieReadSyncer.stop();

  console.log("PASS SDK ReadSeqSyncer markRead ack and inbox read/redaction state");

  // TokenManager 401 invalid_credential single-refresh retry: the first minted
  // token carries an unknown kid, the retry mints a valid token.
  const retryProviderCalls = [];
  const retryHandle = makeSession({
    sub: "retry-probe",
    cursorScope: "live_retry",
    tokenProvider: ({ reason }) => {
      retryProviderCalls.push(reason);
      if (retryProviderCalls.length === 1) {
        return mintToken({
          kind: "human",
          sub: "retry-probe",
          scope: "history",
          kid: `unknown-${RUN_NONCE}`,
        });
      }
      return mintToken({
        kind: "human",
        sub: "retry-probe",
        scope: "history",
      });
    },
  });
  const retryPage = await retryHandle.session.client.listConversations({ limit: 10 });
  assert.ok(Array.isArray(retryPage.conversations));
  assert.equal(retryProviderCalls.length, 2, "401 must trigger exactly one refresh");
  assert.equal(retryProviderCalls[0], "http");
  assert.equal(retryProviderCalls[1], "rejected");

  // Also verify StaleTokenError when provider replays the same rejected token.
  const badToken = mintToken({
    kind: "human",
    sub: "stale-probe",
    scope: "history",
    kid: `unknown-stale-${RUN_NONCE}`,
  });
  const staleHandle = makeSession({
    sub: "stale-probe",
    cursorScope: "live_stale",
    tokenProvider: () => badToken,
  });
  let staleErr = null;
  try {
    await staleHandle.session.client.listConversations({ limit: 10 });
  } catch (error) {
    staleErr = error;
  }
  assert.ok(staleErr, "replaying rejected token must fail");
  assert.equal(isStaleTokenError(staleErr), true, "replayed rejected token must throw StaleTokenError");

  console.log("PASS SDK TokenManager 401 invalid_credential single-refresh retry and StaleTokenError");

  // Removals trigger immediate edge pre-write membership revalidation on the
  // next hint; Alice sending seq 3 forces Charlie's active socket to close 4403.
  const charlieConnectsBeforeRevocation = charlieHandle.wsTracker.connects;
  await serviceSession.client.removeMember(roomId, { kind: "human", sub: "charlie" });
  const message3 = await aliceSession.client.sendMessage(roomId, {
    client_key: createCryptoClientKey(),
    text: "revocation trigger",
  });
  assert.equal(message3.seq, 3);
  aliceSyncer.recordSentMessage(message3);
  await aliceSyncer.waitForSeq(3, { timeoutMs: 20000 });

  const revocation = await withTimeout(
    charlieWatcher.match,
    30000,
    "Charlie RoomSyncer terminal 4403",
  );
  assert.equal(isWebSocketClosedError(revocation.error), true);
  assert.equal(revocation.error.code, 4403);
  assert.equal(
    revocation.info && revocation.info.terminal,
    true,
    "4403 must surface as terminal onError",
  );
  assert.equal(
    isWebSocketClosedError(charlieSyncer.terminalError) && charlieSyncer.terminalError.code === 4403,
    true,
    "terminal 4403 must be recorded on RoomSyncer.terminalError",
  );
  assert.equal(
    charlieHandle.wsTracker.connects,
    charlieConnectsBeforeRevocation,
    "terminal 4403 must not trigger reconnect attempts",
  );
  assert.ok(
    charlieMessageWaiter.all().every((message) => message.seq <= 2),
    "revoked member must not receive post-removal seq 3",
  );
  let waitAfterTerminalErr = null;
  try {
    await charlieSyncer.waitForSeq(3, { timeoutMs: 2000 });
  } catch (error) {
    waitAfterTerminalErr = error;
  }
  assert.ok(waitAfterTerminalErr, "waitForSeq after terminal 4403 must reject");
  assert.equal(isWebSocketClosedError(waitAfterTerminalErr), true);
  assert.equal(waitAfterTerminalErr.code, 4403);

  console.log("PASS SDK RoomSyncer terminal 4403 revocation close and reconnect halt");

  // Verify durable cursor was persisted before dispose({ forgetCursors: true }).
  await aliceSyncer.whenIdle();
  const aliceCursorKey = cursorStorageKey(aliceHandle.scope, roomId);
  assert.equal(
    await aliceHandle.cursorStore.load(aliceCursorKey),
    3,
    "Alice durable cursor must persist seq 3 before disposal",
  );

  assert.equal(
    unexpectedErrors.length,
    0,
    `unexpected syncer errors: ${JSON.stringify(unexpectedErrors)}`,
  );

  // Alice is a manager carrying conversations:delete.
  await aliceSession.client.deleteGroup(roomId);
  let historyError = null;
  try {
    await aliceSession.client.getHistory(roomId, { after: 0, limit: 10 });
  } catch (error) {
    historyError = error;
  }
  assert.ok(historyError, "getHistory after hard deletion must throw");
  assert.equal(isMessagingError(historyError), true);
  assert.equal(historyError.status, 404);
  assert.equal(historyError.code, "unavailable");

  console.log("PASS SDK deleteGroup hard deletion and subsequent getHistory 404 unavailable");
  return { aliceHandle, aliceCursorKey };
}

async function main() {
  assert.equal(SCHEMA_VERSION, 5);
  assert.equal(typeof MessagingSession, "function");
  assert.equal(typeof MessagingClient, "function");
  assert.equal(typeof TokenManager, "function");
  assert.equal(typeof MemoryCursorStore, "function");
  assert.equal(typeof newClientKey, "function");
  assert.equal(typeof isMessagingError, "function");
  assert.equal(typeof isWebSocketClosedError, "function");
  assert.equal(typeof isStaleTokenError, "function");
  assert.equal(typeof createFetchHttpTransport, "function");
  assert.equal(typeof createBrowserWebSocketTransport, "function");
  assert.equal(typeof createCryptoClientKey, "function");
  console.log("PASS TypeScript SDK exports and SCHEMA_VERSION === 5");

  let primaryError = null;
  let lifecycleResult = null;
  try {
    await verifyHttpCors();
    console.log("PASS HTTP CORS exact-origin enforcement");
    await verifyWebSocketOrigin();
    console.log("PASS WebSocket Origin upgrade enforcement");
    lifecycleResult = await verifySdkLifecycle();
  } catch (error) {
    primaryError = error;
    throw error;
  } finally {
    const cleanupErrors = [];
    for (const entry of sessions) {
      try {
        await entry.session.dispose({ forgetCursors: true });
      } catch (error) {
        cleanupErrors.push(error);
      }
    }
    if (!primaryError && lifecycleResult) {
      try {
        const afterDispose = await lifecycleResult.aliceHandle.cursorStore.load(
          lifecycleResult.aliceCursorKey,
        );
        assert.equal(
          afterDispose,
          null,
          "dispose({ forgetCursors: true }) must wipe stored room cursor",
        );
        console.log("PASS SDK dispose({ forgetCursors: true }) wipes persisted cursors");
      } catch (error) {
        cleanupErrors.push(error);
      }
    }
    if (!primaryError && cleanupErrors.length > 0) {
      throw cleanupErrors[0];
    }
  }
  console.log("PASS TypeScript SDK and CORS/Origin live verification complete");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
