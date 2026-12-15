import assert from "node:assert/strict";
import test from "node:test";
import {
  loadSdk,
  FakeClock,
  FakeHttpTransport,
  jsonResponse,
  makeJwt,
  flushMicrotasks,
} from "./_test_helpers.mjs";

const { sdk } = await loadSdk();

const TS = "2026-12-04T12:00:00.000000Z";
const CONV = "11111111-1111-4111-8111-111111111111";
const INVITE = "22222222-2222-4222-8222-222222222222";
const MSG_ID = "33333333-3333-4333-8333-333333333333";

function clientWith(transport, tokens = () => "tok-fixed", extra = {}) {
  return new sdk.MessagingClient(
    Object.assign({ baseUrl: "https://api.example.test/", http: transport, tokens }, extra),
  );
}

function normalMessage(seq = 1, extra = {}) {
  return Object.assign(
    {
      id: MSG_ID,
      seq,
      sender: "human:alice",
      created_at: TS,
      text: "hello",
    },
    extra,
  );
}

function tombstoneMessage(seq = 1) {
  return {
    id: MSG_ID,
    seq,
    sender: "human:alice",
    created_at: TS,
    redacted_at: TS,
  };
}

function pendingInvitation() {
  return {
    id: INVITE,
    conversation_id: CONV,
    inviter: "human:alice",
    invitee: "human:charlie",
    status: "pending",
    created_at: TS,
    expires_at: "2026-12-05T12:00:00.000000Z",
  };
}

function acceptedInvitation() {
  return Object.assign(pendingInvitation(), {
    status: "accepted",
    resolved_at: TS,
  });
}

function hasContentTypeHeader(req) {
  const keys = Object.keys(req.headers);
  return keys.some((key) => key.toLowerCase() === "content-type");
}

test("MessagingClient executes all 20 operations plus getHistoryMessages", async () => {
  const transport = new FakeHttpTransport();
  const client = clientWith(transport);
  const requests = [];

  // provisionConversation
  transport.pushResponse(jsonResponse(200, { id: CONV }));
  assert.deepEqual(
    await client.provisionConversation({
      kind: "group",
      visibility: "public",
      admission: "open",
      client_key: "key-1",
      members: [{ kind: "human", sub: "alice", role: "manager" }],
    }),
    { id: CONV },
  );
  requests.push(transport.requests.at(-1));

  // listConversations
  transport.pushResponse(jsonResponse(200, { conversations: [], next_cursor: "next" }));
  await client.listConversations({ limit: 50, cursor: "cur", kind: "group" });
  requests.push(transport.requests.at(-1));

  // discoverConversations
  transport.pushResponse(
    jsonResponse(200, {
      conversations: [
        {
          id: CONV,
          kind: "group",
          visibility: "public",
          admission: "open",
          created_at: TS,
        },
      ],
    }),
  );
  await client.discoverConversations({ limit: 10, cursor: "dc", admission: "open" });
  requests.push(transport.requests.at(-1));

  // joinOpenGroup
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(await client.joinOpenGroup("room/A b%"), undefined);
  requests.push(transport.requests.at(-1));

  // leaveGroup
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(await client.leaveGroup("c1"), undefined);
  requests.push(transport.requests.at(-1));

  // deleteGroup
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(await client.deleteGroup("c2"), undefined);
  requests.push(transport.requests.at(-1));

  // listMembers
  transport.pushResponse(
    jsonResponse(200, {
      members: [{ principal: "human:alice", role: "manager", joined_at: TS }],
      next_cursor: "mnext",
    }),
  );
  await client.listMembers("c3", { limit: 50, cursor: "mc" });
  requests.push(transport.requests.at(-1));

  // addMember
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(await client.addMember("c3", { kind: "human", sub: "bob" }), undefined);
  requests.push(transport.requests.at(-1));
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(
    await client.addMember("c3", { kind: "human", sub: "bob", role: "manager" }),
    undefined,
  );
  requests.push(transport.requests.at(-1));

  // removeMember
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(await client.removeMember("c3", { kind: "human", sub: "bob" }), undefined);
  requests.push(transport.requests.at(-1));

  // setMemberRole
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(
    await client.setMemberRole("c3", { kind: "human", sub: "bob", role: "manager" }),
    undefined,
  );
  requests.push(transport.requests.at(-1));

  // markRead
  transport.pushResponse(
    jsonResponse(200, { read_seq: 0, last_seq: 0, unread_count: 0 }),
  );
  assert.deepEqual(await client.markRead("c4", 0), {
    read_seq: 0,
    last_seq: 0,
    unread_count: 0,
  });
  requests.push(transport.requests.at(-1));

  // sendMessage
  transport.pushResponse(
    jsonResponse(
      200,
      normalMessage(1, {
        mentions: ["human:bob"],
        metadata: { a: 1 },
      }),
    ),
  );
  await client.sendMessage("c4", {
    client_key: "k1",
    text: "hello",
    reply_to_seq: 0,
    mentions: [{ kind: "human", sub: "bob" }],
    metadata: { a: 1 },
  });
  requests.push(transport.requests.at(-1));

  // getHistory
  transport.pushResponse(jsonResponse(200, { messages: [normalMessage(1)], last_seq: 1 }));
  await client.getHistory("c4", { limit: 50, after: 0 });
  requests.push(transport.requests.at(-1));

  // getHistoryMessages
  transport.pushResponse(jsonResponse(200, { messages: [normalMessage(1)], last_seq: 1 }));
  const messages = await client.getHistoryMessages("c4", { limit: 20, before: 5 });
  assert.equal(messages.length, 1);
  requests.push(transport.requests.at(-1));

  // redactMessage
  transport.pushResponse(jsonResponse(200, tombstoneMessage(1)));
  assert.equal((await client.redactMessage("c4", 7)).seq, 1);
  requests.push(transport.requests.at(-1));

  // createInvitation
  transport.pushResponse(jsonResponse(200, pendingInvitation()));
  await client.createInvitation("c5", { kind: "human", sub: "charlie", ttl_seconds: 0 });
  requests.push(transport.requests.at(-1));

  // listRoomInvitations
  transport.pushResponse(jsonResponse(200, { invitations: [pendingInvitation()] }));
  await client.listRoomInvitations("c5", { limit: 20, cursor: "ic" });
  requests.push(transport.requests.at(-1));

  // revokeInvitation
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(await client.revokeInvitation("c5", "inv/1%"), undefined);
  requests.push(transport.requests.at(-1));

  // listIncomingInvitations
  transport.pushResponse(jsonResponse(200, { invitations: [pendingInvitation()] }));
  await client.listIncomingInvitations({ limit: 20, cursor: "inc" });
  requests.push(transport.requests.at(-1));

  // acceptInvitation
  transport.pushResponse(jsonResponse(200, acceptedInvitation()));
  assert.equal((await client.acceptInvitation("inv 1")).status, "accepted");
  requests.push(transport.requests.at(-1));

  // declineInvitation
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  assert.equal(await client.declineInvitation("inv 1"), undefined);
  requests.push(transport.requests.at(-1));

  assert.equal(transport.requests.length > 20, true);

  // Verify representative requests and headers.
  const provisionReq = requests[0];
  assert.equal(provisionReq.method, "POST");
  assert.equal(provisionReq.url, "https://api.example.test/v1/conversations");
  assert.equal(provisionReq.headers.Authorization, "Bearer tok-fixed");
  assert.equal(provisionReq.headers["Content-Type"], "application/json");
  assert.deepEqual(JSON.parse(provisionReq.body), {
    kind: "group",
    visibility: "public",
    admission: "open",
    client_key: "key-1",
    members: [{ kind: "human", sub: "alice", role: "manager" }],
  });

  assert.equal(
    requests[1].url,
    "https://api.example.test/v1/conversations?limit=50&cursor=cur&kind=group",
  );
  assert.equal(requests[1].headers["Content-Type"], undefined);
  assert.equal(requests[1].body, null);
  assert.equal(
    requests[2].url,
    "https://api.example.test/v1/discover/conversations?limit=10&cursor=dc&admission=open",
  );
  assert.equal(requests[3].url, "https://api.example.test/v1/conversations/room%2FA%20b%25/join");
  assert.equal(requests[4].url, "https://api.example.test/v1/conversations/c1/leave");
  assert.equal(requests[5].url, "https://api.example.test/v1/conversations/c2/delete");
  assert.equal(requests[6].url, "https://api.example.test/v1/conversations/c3/members?limit=50&cursor=mc");
  assert.deepEqual(JSON.parse(requests[7].body), { kind: "human", sub: "bob" });
  assert.deepEqual(JSON.parse(requests[8].body), { kind: "human", sub: "bob", role: "manager" });
  assert.deepEqual(JSON.parse(requests[9].body), { kind: "human", sub: "bob" });
  assert.deepEqual(JSON.parse(requests[10].body), { kind: "human", sub: "bob", role: "manager" });
  assert.deepEqual(JSON.parse(requests[11].body), { seq: 0 });
  const sendBody = JSON.parse(requests[12].body);
  assert.equal(sendBody.reply_to_seq, 0);
  assert.deepEqual(sendBody.mentions, [{ kind: "human", sub: "bob" }]);
  assert.deepEqual(sendBody.metadata, { a: 1 });
  assert.equal(requests[13].url, "https://api.example.test/v1/conversations/c4/messages?limit=50&after=0");
  assert.equal(requests[14].url, "https://api.example.test/v1/conversations/c4/messages?limit=20&before=5");
  assert.equal(requests[15].url, "https://api.example.test/v1/conversations/c4/messages/7/redact");
  assert.deepEqual(JSON.parse(requests[16].body), {
    kind: "human",
    sub: "charlie",
    ttl_seconds: 0,
  });
  assert.equal(requests[17].url, "https://api.example.test/v1/conversations/c5/invitations?limit=20&cursor=ic");
  assert.equal(
    requests[18].url,
    "https://api.example.test/v1/conversations/c5/invitations/inv%2F1%25/revoke",
  );
  assert.equal(requests[19].url, "https://api.example.test/v1/invitations?limit=20&cursor=inc");
  assert.equal(requests[20].url, "https://api.example.test/v1/invitations/inv%201/accept");
  assert.equal(requests[21].url, "https://api.example.test/v1/invitations/inv%201/decline");

  // All empty-body POSTs use body null and no Content-Type header.
  for (const index of [3, 4, 5, 15, 18, 20, 21]) {
    const req = requests[index];
    assert.equal(req.body, null, `request ${index} must have null body`);
    assert.equal(hasContentTypeHeader(req), false, `request ${index} must not set Content-Type`);
  }
  // GET requests also have null body and no Content-Type.
  for (const index of [1, 2, 6, 13, 14, 17, 19]) {
    assert.equal(requests[index].body, null);
    assert.equal(hasContentTypeHeader(requests[index]), false);
  }
});

test("MessagingClient optional-field omission vs explicit empty and zero pass-through", async () => {
  const transport = new FakeHttpTransport();
  const client = clientWith(transport);

  transport.pushResponse(jsonResponse(200, { id: CONV }));
  await client.provisionConversation({
    kind: "direct",
    visibility: "private",
    admission: "managed",
    members: [
      { kind: "human", sub: "alice" },
      { kind: "human", sub: "bob" },
    ],
  });
  assert.deepEqual(JSON.parse(transport.requests[0].body), {
    kind: "direct",
    visibility: "private",
    admission: "managed",
    members: [
      { kind: "human", sub: "alice" },
      { kind: "human", sub: "bob" },
    ],
  });
  assert.equal("client_key" in JSON.parse(transport.requests[0].body), false);

  transport.pushResponse(jsonResponse(200, { id: CONV }));
  await client.provisionConversation({
    kind: "group",
    visibility: "private",
    admission: "managed",
    client_key: "",
    members: [{ kind: "human", sub: "alice" }],
  });
  assert.equal(JSON.parse(transport.requests[1].body).client_key, "");

  transport.pushResponse(jsonResponse(200, { conversations: [] }));
  await client.listConversations();
  assert.equal(transport.requests[2].url, "https://api.example.test/v1/conversations");

  transport.pushResponse(jsonResponse(200, { conversations: [] }));
  await client.listConversations({ limit: 0, cursor: "" });
  assert.equal(
    transport.requests[3].url,
    "https://api.example.test/v1/conversations?limit=0&cursor=",
  );

  transport.pushResponse(jsonResponse(200, normalMessage(1)));
  await client.sendMessage("c", { client_key: "k", text: "hi" });
  assert.deepEqual(JSON.parse(transport.requests[4].body), { client_key: "k", text: "hi" });

  transport.pushResponse(jsonResponse(200, pendingInvitation()));
  await client.createInvitation("c", { kind: "human", sub: "charlie" });
  assert.deepEqual(JSON.parse(transport.requests[5].body), { kind: "human", sub: "charlie" });

  transport.pushResponse({ status: 204, headers: {}, body: "" });
  await client.addMember("c", { kind: "human", sub: "bob" });
  assert.deepEqual(JSON.parse(transport.requests[6].body), { kind: "human", sub: "bob" });
  assert.equal("role" in JSON.parse(transport.requests[6].body), false);

  transport.pushResponse(jsonResponse(200, { messages: [], last_seq: 0 }));
  await client.getHistory("c");
  assert.equal(transport.requests[7].url, "https://api.example.test/v1/conversations/c/messages");

  transport.pushResponse(jsonResponse(200, { messages: [], last_seq: 0 }));
  await client.getHistory("c", { limit: 0, after: 0, before: undefined });
  assert.equal(
    transport.requests[8].url,
    "https://api.example.test/v1/conversations/c/messages?limit=0&after=0",
  );
});

test("MessagingClient encodes path segments and validates redaction sequence", async () => {
  const transport = new FakeHttpTransport();
  const client = clientWith(transport);
  transport.pushResponse({ status: 204, headers: {}, body: "" });
  await client.joinOpenGroup("a/b%c d!e'f(g)h*i~j");
  assert.equal(
    transport.requests[0].url,
    "https://api.example.test/v1/conversations/a%2Fb%25c%20d%21e%27f%28g%29h%2Ai~j/join",
  );

  for (const bad of [0, -1, 1.5, "0", "01", "-1", "1.0", "abc", "9223372036854775808", ""]) {
    await assert.rejects(
      () => client.redactMessage("c", bad),
      (error) => sdk.isValidationError(error),
      `redactMessage should reject ${String(bad)}`,
    );
  }
  transport.pushResponse(jsonResponse(200, tombstoneMessage(3)));
  await client.redactMessage("c", "9223372036854775807");
  assert.equal(
    transport.requests[1].url,
    "https://api.example.test/v1/conversations/c/messages/9223372036854775807/redact",
  );

  await assert.rejects(() => client.joinOpenGroup(""), (error) => sdk.isValidationError(error));
  await assert.rejects(() => client.acceptInvitation(""), (error) => sdk.isValidationError(error));
  const requestsBeforeTraversal = transport.requests.length;
  for (const traversal of [".", ".."]) {
    await assert.rejects(
      () => client.joinOpenGroup(traversal),
      (error) => sdk.isValidationError(error),
      `conversationId ${traversal} must be rejected`,
    );
    await assert.rejects(
      () => client.listMembers(traversal),
      (error) => sdk.isValidationError(error),
      `conversationId ${traversal} must be rejected`,
    );
    await assert.rejects(
      () => client.acceptInvitation(traversal),
      (error) => sdk.isValidationError(error),
      `inviteId ${traversal} must be rejected`,
    );
    await assert.rejects(
      () => client.revokeInvitation("c", traversal),
      (error) => sdk.isValidationError(error),
      `inviteId ${traversal} must be rejected`,
    );
  }
  assert.equal(transport.requests.length, requestsBeforeTraversal, "path traversal must fail before HTTP");
});

test("MessagingClient 401 invalid_credential single-refresh retry", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  let calls = 0;
  const first = makeJwt({ payload: { sub: "alice", iat: 100, exp: 400 } });
  const second = makeJwt({ payload: { sub: "alice", iat: 101, exp: 401 } });
  const manager = new sdk.TokenManager({
    clock,
    expectedSub: "alice",
    provider: () => {
      calls += 1;
      return { token: calls === 1 ? first : second, expiresIn: 300 };
    },
  });
  try {
    const transport = new FakeHttpTransport();
    transport.setHandler((req) => {
      if (req.headers.Authorization === "Bearer " + first) {
        return jsonResponse(401, { error: "invalid_credential" });
      }
      if (req.headers.Authorization === "Bearer " + second) {
        return jsonResponse(200, { conversations: [] });
      }
      throw new Error("unexpected auth header");
    });
    const client = clientWith(transport, manager);
    const page = await client.listConversations({ limit: 50 });
    assert.deepEqual(page.conversations, []);
    assert.equal(calls, 2);
    assert.equal(transport.requests.length, 2);
    assert.equal(transport.requests[0].headers.Authorization, "Bearer " + first);
    assert.equal(transport.requests[1].headers.Authorization, "Bearer " + second);
  } finally {
    manager.dispose();
  }
});

test("MessagingClient retries a mutation once after 401 invalid_credential", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  let calls = 0;
  const first = makeJwt({ payload: { sub: "alice", iat: 100, exp: 400 } });
  const second = makeJwt({ payload: { sub: "alice", iat: 101, exp: 401 } });
  const manager = new sdk.TokenManager({
    clock,
    provider: () => {
      calls += 1;
      return { token: calls === 1 ? first : second, expiresIn: 300 };
    },
  });
  try {
    const transport = new FakeHttpTransport();
    transport.setHandler((req) => {
      if (req.headers.Authorization === "Bearer " + first) {
        return jsonResponse(401, { error: "invalid_credential" });
      }
      return jsonResponse(200, normalMessage(1));
    });
    const client = clientWith(transport, manager);
    const message = await client.sendMessage("c", { client_key: "k", text: "hi" });
    assert.equal(message.seq, 1);
    assert.equal(transport.requests.length, 2);
    assert.equal(calls, 2);
  } finally {
    manager.dispose();
  }
});

test("MessagingClient concurrent 401 retries deduplicate the token refresh via CAS", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const first = makeJwt({ payload: { sub: "alice", iat: 100, exp: 400 } });
  const second = makeJwt({ payload: { sub: "alice", iat: 101, exp: 401 } });
  let providerCalls = 0;
  let releaseSecond;
  const manager = new sdk.TokenManager({
    clock,
    provider: () => {
      providerCalls += 1;
      if (providerCalls === 1) {
        return { token: first, expiresIn: 300 };
      }
      if (providerCalls === 2) {
        return new Promise((resolve) => {
          releaseSecond = resolve;
        });
      }
      return { token: second, expiresIn: 300 };
    },
  });
  try {
    const transport = new FakeHttpTransport();
    transport.setHandler((req) => {
      if (req.headers.Authorization === "Bearer " + first) {
        return jsonResponse(401, { error: "invalid_credential" });
      }
      if (req.headers.Authorization === "Bearer " + second) {
        return jsonResponse(200, { conversations: [] });
      }
      throw new Error("unexpected auth");
    });
    const client = clientWith(transport, manager);
    const p1 = client.listConversations();
    const p2 = client.listConversations();
    await flushMicrotasks(20);
    // Both requests used the first token and got 401; one refresh is in flight.
    assert.equal(providerCalls, 2);
    assert.equal(transport.requests.length, 2);
    assert.equal(transport.requests[0].headers.Authorization, "Bearer " + first);
    assert.equal(transport.requests[1].headers.Authorization, "Bearer " + first);
    releaseSecond({ token: second, expiresIn: 300 });
    const [r1, r2] = await Promise.all([p1, p2]);
    assert.deepEqual(r1.conversations, []);
    assert.deepEqual(r2.conversations, []);
    assert.equal(providerCalls, 2);
    assert.equal(transport.requests.length, 4);
    assert.equal(transport.requests[2].headers.Authorization, "Bearer " + second);
    assert.equal(transport.requests[3].headers.Authorization, "Bearer " + second);
  } finally {
    manager.dispose();
  }
});

test("MessagingClient surfaces StaleTokenError without sending a second HTTP call", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const first = makeJwt({ payload: { sub: "alice", iat: 100, exp: 400 } });
  let calls = 0;
  const manager = new sdk.TokenManager({
    clock,
    provider: () => {
      calls += 1;
      // First and second calls return the same rejected token.
      return { token: first, expiresIn: 300 };
    },
  });
  try {
    const transport = new FakeHttpTransport();
    transport.pushResponse(jsonResponse(401, { error: "invalid_credential" }));
    const client = clientWith(transport, manager);
    await assert.rejects(
      () => client.listConversations(),
      (error) => sdk.isStaleTokenError(error),
    );
    assert.equal(calls, 2);
    assert.equal(transport.requests.length, 1);
  } finally {
    manager.dispose();
  }
});

test("MessagingClient never auto-retries 403, 503, network errors or non-TokenManager 401s", async () => {
  const transport = new FakeHttpTransport();
  const client = clientWith(transport);

  transport.pushResponse(jsonResponse(403, { error: "scope_denied" }));
  await assert.rejects(
    () => client.listConversations(),
    (error) => sdk.isMessagingError(error) && error.status === 403 && error.code === "scope_denied",
  );
  assert.equal(transport.requests.length, 1);

  transport.pushResponse(jsonResponse(503, { error: "storage_unavailable" }));
  await assert.rejects(
    () => client.listConversations(),
    (error) =>
      sdk.isMessagingError(error) &&
      error.status === 503 &&
      error.code === "storage_unavailable",
  );
  assert.equal(transport.requests.length, 2);

  transport.pushError(new sdk.TransportError("network", new Error("offline")));
  await assert.rejects(
    () => client.listConversations(),
    (error) => sdk.isTransportError(error) && error.kind === "network",
  );
  assert.equal(transport.requests.length, 3);

  transport.pushResponse(jsonResponse(401, { error: "invalid_credential" }));
  await assert.rejects(
    () => client.listConversations(),
    (error) =>
      sdk.isMessagingError(error) &&
      error.status === 401 &&
      error.code === "invalid_credential",
  );
  assert.equal(transport.requests.length, 4);
});

test("MessagingClient strict response parsing, safe integers and HTTP errors", async () => {
  const transport = new FakeHttpTransport();
  const client = clientWith(transport);

  transport.pushResponse(
    jsonResponse(403, { error: "scope_denied" }),
  );
  transport.pushResponse(
    jsonResponse(404, { error: "unavailable" }),
  );
  transport.pushResponse(jsonResponse(409, { error: "key_conflict" }));
  transport.pushResponse(jsonResponse(400, { error: "invalid_request" }));
  transport.pushResponse(jsonResponse(405, { error: "method_not_allowed" }));
  transport.pushResponse(jsonResponse(409, { error: "last_manager" }));
  transport.pushResponse(jsonResponse(409, { error: "already_member" }));
  transport.pushResponse(jsonResponse(409, { error: "invite_pending" }));
  transport.pushResponse(jsonResponse(409, { error: "invite_accepted" }));
  transport.pushResponse(jsonResponse(409, { error: "recall_window_expired" }));
  transport.pushResponse(jsonResponse(409, { error: "reply_target_not_found" }));
  transport.pushResponse(jsonResponse(409, { error: "mention_not_member" }));
  transport.pushResponse(jsonResponse(503, { error: "storage_unavailable" }));
  transport.pushResponse(jsonResponse(403, { error: "forbidden" }));
  transport.pushResponse(jsonResponse(400, { error: "brand_new_code" }));
  transport.pushResponse({ status: 502, headers: {}, body: "<html>bad gateway</html>" });

  const expectedCodes = [
    [403, "scope_denied"],
    [404, "unavailable"],
    [409, "key_conflict"],
    [400, "invalid_request"],
    [405, "method_not_allowed"],
    [409, "last_manager"],
    [409, "already_member"],
    [409, "invite_pending"],
    [409, "invite_accepted"],
    [409, "recall_window_expired"],
    [409, "reply_target_not_found"],
    [409, "mention_not_member"],
    [503, "storage_unavailable"],
    [403, "forbidden"],
    [400, "brand_new_code"],
    [502, "http_error"],
  ];
  for (const [status, code] of expectedCodes) {
    await assert.rejects(
      () => client.listConversations(),
      (error) =>
        sdk.isMessagingError(error) && error.status === status && error.code === code,
    );
  }

  // Max safe integer accepted.
  transport.pushResponse({
    status: 200,
    headers: { "content-type": "application/json" },
    body: '{"messages":[],"last_seq":9007199254740991}',
  });
  const maxPage = await client.getHistory("c");
  assert.equal(maxPage.last_seq, 9007199254740991);

  // Unsafe integer tokens fail before Number coercion.
  for (const body of [
    '{"messages":[],"last_seq":9007199254740992}',
    '{"messages":[{"id":"i","seq":9007199254740992,"sender":"human:a","created_at":"' +
      TS +
      '","text":"x"}],"last_seq":1}',
    '{"messages":[],"last_seq":9223372036854775807}',
  ]) {
    transport.pushResponse({ status: 200, headers: {}, body });
    await assert.rejects(
      () => client.getHistory("c"),
      (error) => sdk.isProtocolError(error) && error.code === "unsafe_integer",
    );
  }

  for (const body of [
    '{"messages":[],"last_seq":1.0}',
    '{"messages":[],"last_seq":"1"}',
    '{"messages":[],"last_seq":true}',
    '{"messages":[],"last_seq":-1}',
  ]) {
    transport.pushResponse({ status: 200, headers: {}, body });
    await assert.rejects(
      () => client.getHistory("c"),
      (error) => sdk.isProtocolError(error) && error.code === "invalid_response",
    );
  }

  const invalidReadStates = [
    '{"read_seq":1.0,"last_seq":1,"unread_count":0}',
    '{"read_seq":"1","last_seq":1,"unread_count":0}',
    '{"read_seq":0,"last_seq":1,"unread_count":-1}',
  ];
  for (const body of invalidReadStates) {
    transport.pushResponse({ status: 200, headers: {}, body });
    await assert.rejects(
      () => client.markRead("c", 1),
      (error) => sdk.isProtocolError(error),
    );
  }

  transport.pushResponse({ status: 200, headers: {}, body: "not json" });
  await assert.rejects(
    () => client.listConversations(),
    (error) => sdk.isProtocolError(error) && error.code === "invalid_response",
  );

  // Invalid timestamp on a response message surfaces invalid_timestamp.
  transport.pushResponse(
    jsonResponse(200, {
      messages: [normalMessage(1, { created_at: "2026-02-30T00:00:00.000000Z" })],
      last_seq: 1,
    }),
  );
  await assert.rejects(
    () => client.getHistory("c"),
    (error) => sdk.isProtocolError(error) && error.code === "invalid_timestamp",
  );

  // Invalid invitation resolved_at state.
  transport.pushResponse(
    jsonResponse(200, Object.assign(pendingInvitation(), { resolved_at: TS })),
  );
  await assert.rejects(
    () => client.createInvitation("c", { kind: "human", sub: "charlie" }),
    (error) => sdk.isProtocolError(error),
  );
});

test("MessagingClient advisory metadata validation can be disabled", async () => {
  const transport = new FakeHttpTransport();
  const client = clientWith(transport);
  await assert.rejects(
    () =>
      client.sendMessage("c", {
        client_key: "k",
        text: "hi",
        metadata: { bad: 1.5 },
      }),
    (error) => sdk.isValidationError(error),
  );
  assert.equal(transport.requests.length, 0);

  const permissive = clientWith(transport, () => "tok", { validateMetadata: false });
  transport.pushResponse(jsonResponse(200, normalMessage(1)));
  await permissive.sendMessage("c", {
    client_key: "k",
    text: "hi",
    metadata: { bad: 1.5 },
  });
  assert.deepEqual(JSON.parse(transport.requests[0].body).metadata, { bad: 1.5 });
});

test("WebStorageCursorStore maps empty strings to null and rejects corrupt values", async () => {
  const values = new Map();
  const storage = {
    getItem(key) {
      return values.has(key) ? values.get(key) : null;
    },
    setItem(key, value) {
      values.set(key, value);
    },
    removeItem(key) {
      values.delete(key);
    },
  };
  const store = new sdk.WebStorageCursorStore(storage);
  const key = sdk.cursorStorageKey("alice", CONV);
  assert.equal(key, `msg:v1:alice:${CONV}`);
  assert.equal(await store.load(key), null);

  values.set(key, "");
  assert.equal(await store.load(key), null);
  values.set(key, "0");
  assert.equal(await store.load(key), 0);
  await store.save(key, 42);
  assert.equal(values.get(key), "42");
  assert.equal(await store.load(key), 42);
  await store.remove(key);
  assert.equal(values.get(key), undefined);
  assert.equal(await store.load(key), null);

  for (const corrupt of ["abc", "-1", "01", "1.5", "9007199254740992", " 1", "1 "]) {
    values.set(key, corrupt);
    await assert.rejects(
      () => store.load(key),
      (error) => sdk.isValidationError(error),
      `corrupt cursor ${corrupt}`,
    );
  }

  const memory = new sdk.MemoryCursorStore();
  assert.equal(await memory.load(key), null);
  await memory.save(key, 7);
  assert.equal(await memory.load(key), 7);
  await memory.remove(key);
  assert.equal(await memory.load(key), null);
});

test("MessagingClient validates constructor and honors pre-cancelled signals", async () => {
  assert.throws(
    () => new sdk.MessagingClient({ baseUrl: "", http: new FakeHttpTransport(), tokens: () => "t" }),
    (error) => sdk.isValidationError(error),
  );
  assert.throws(
    () => new sdk.MessagingClient({ baseUrl: "https://x", http: {}, tokens: () => "t" }),
    (error) => sdk.isValidationError(error),
  );
  const transport = new FakeHttpTransport();
  const client = clientWith(transport);
  const source = sdk.createCancelSource();
  source.cancel();
  await assert.rejects(
    () => client.listConversations({}, { signal: source.signal }),
    (error) => sdk.isTransportError(error) && error.kind === "cancelled",
  );
  assert.equal(transport.requests.length, 0);
});
