import assert from "node:assert/strict";
import test from "node:test";
import { loadSdk, makeJwt, FakeClock } from "./_test_helpers.mjs";

const { sdk } = await loadSdk();

test("utf8ByteLength counts UTF-8 bytes including lone surrogates as three", () => {
  assert.equal(sdk.utf8ByteLength(""), 0);
  assert.equal(sdk.utf8ByteLength("abc"), 3);
  assert.equal(sdk.utf8ByteLength("é"), 2);
  assert.equal(sdk.utf8ByteLength("中"), 3);
  assert.equal(sdk.utf8ByteLength("😀"), 4);
  assert.equal(sdk.utf8ByteLength("\uD800"), 3);
  assert.equal(sdk.utf8ByteLength("\uDC00"), 3);
  assert.equal(sdk.utf8ByteLength("a\uD83D\uDE00b"), 6);
  assert.equal(sdk.utf8ByteLength("\uD83Dx"), 4);
  assert.equal(sdk.utf8ByteLength("x".repeat(8192)), 8192);
  assert.equal(sdk.utf8ByteLength("x".repeat(8193)), 8193);
});

test("isValidMessageText matches Go unicode.IsSpace whitespace rules", () => {
  assert.equal(sdk.isValidMessageText("hello"), true);
  assert.equal(sdk.isValidMessageText("😀"), true);
  assert.equal(sdk.isValidMessageText(""), false);
  assert.equal(sdk.isValidMessageText("   \t\n\v\f\r"), false);
  assert.equal(sdk.isValidMessageText("\u0085"), false, "NEL is Go whitespace");
  assert.equal(sdk.isValidMessageText("\u00a0"), false, "NBSP is Go whitespace");
  assert.equal(sdk.isValidMessageText("\u1680"), false);
  assert.equal(sdk.isValidMessageText("\u2000\u200a"), false);
  assert.equal(sdk.isValidMessageText("\u2028\u2029"), false);
  assert.equal(sdk.isValidMessageText("\u202f\u205f\u3000"), false);
  assert.equal(sdk.isValidMessageText("\uFEFF"), true, "BOM is not Go whitespace");
  assert.equal(sdk.isValidMessageText("a\u0000b"), false);
  assert.equal(sdk.isValidMessageText("x".repeat(8192)), true);
  assert.equal(sdk.isValidMessageText("x".repeat(8193)), false);
});

test("defaultClock.monotonicMs accumulates positive deltas across backward wall-clock jumps", () => {
  const original = Date.now;
  const base = sdk.defaultClock.wallNowMs() + 10000;
  let current = base;
  Date.now = () => current;
  try {
    const first = sdk.defaultClock.monotonicMs();
    current = base - 5000;
    assert.equal(sdk.defaultClock.monotonicMs(), first);
    current = base - 4000;
    assert.equal(sdk.defaultClock.monotonicMs(), first + 1000);
  } finally {
    Date.now = original;
  }
});

test("validateMetadata canonicalizes sorting, escapes, astral text and integers", () => {
  const value = {
    b: 1,
    a: "\b\f\n\r\t\u0001\"\\",
    astral: "😀",
    nested: { z: null, y: [true, false, -2, 0] },
  };
  const result = sdk.validateMetadata(value);
  assert.equal(result.ok, true);
  assert.equal(
    result.canonicalJson,
    '{"a":"\\b\\f\\n\\r\\t\\u0001\\"\\\\","astral":"😀","b":1,"nested":{"y":[true,false,-2,0],"z":null}}',
  );
  assert.equal(result.byteLength, sdk.utf8ByteLength(result.canonicalJson));
  assert.equal(sdk.canonicalizeMetadata(value), result.canonicalJson);

  const keyOrder = sdk.validateMetadata({ "😀": 1, "\uE000": 2 });
  assert.equal(keyOrder.ok, true);
  assert.equal(keyOrder.canonicalJson, '{"\uE000":2,"😀":1}');

  const negativeZero = sdk.validateMetadataRawJson('{"n":-0}');
  assert.equal(negativeZero.ok, true);
  assert.equal(negativeZero.canonicalJson, '{"n":0}');

  const surrogateEscape = sdk.validateMetadataRawJson('{"s":"\\uD83D\\uDE00"}');
  assert.equal(surrogateEscape.ok, true);
  assert.equal(surrogateEscape.canonicalJson, '{"s":"😀"}');
});

test("validateMetadata enforces every metadata.go bound", () => {
  assert.deepEqual(sdk.validateMetadata(null).ok, false);
  assert.deepEqual(sdk.validateMetadata([]).ok, false);
  assert.deepEqual(sdk.validateMetadata("x").ok, false);
  assert.deepEqual(sdk.validateMetadata({ n: null }).ok, true);

  // integers
  assert.equal(sdk.validateMetadata({ n: 9007199254740991 }).ok, true);
  assert.equal(sdk.validateMetadata({ n: -9007199254740991 }).ok, true);
  assert.equal(sdk.validateMetadata({ n: 9007199254740992 }).ok, false);
  assert.equal(sdk.validateMetadata({ n: 1.5 }).ok, false);
  assert.equal(sdk.validateMetadata({ n: Number.NaN }).ok, false);
  assert.equal(sdk.validateMetadata({ n: Number.POSITIVE_INFINITY }).ok, false);
  assert.equal(sdk.validateMetadata({ n: undefined }).ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"n":9007199254740992}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"n":1.0}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"n":1e2}').ok, false);

  // strings, NUL and surrogates
  assert.equal(sdk.validateMetadata({ s: "a\u0000b" }).ok, false);
  assert.equal(sdk.validateMetadata({ s: "\uD800" }).ok, false);
  assert.equal(sdk.validateMetadata({ s: "\uDC00" }).ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"s":"\\u0000"}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"s":"\\uD800"}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"s":"\\uDC00"}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"s":"\\uD800x"}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"s":"x"}\u0000').ok, false);

  // duplicate keys and malformed raw JSON
  assert.equal(sdk.validateMetadataRawJson('{"a":1,"a":2}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"a":1,}').ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"a":1} trailing').ok, false);
  assert.equal(sdk.validateMetadataRawJson("null").ok, false);
  assert.equal(sdk.validateMetadataRawJson("[1]").ok, false);
  assert.equal(sdk.validateMetadataRawJson("").ok, false);

  // keys bounds
  const emptyKey = {};
  emptyKey[""] = 1;
  assert.equal(sdk.validateMetadata(emptyKey).ok, false);
  assert.equal(sdk.validateMetadata({ ["k".repeat(64)]: 1 }).ok, true);
  assert.equal(sdk.validateMetadata({ ["k".repeat(65)]: 1 }).ok, false);
  assert.equal(sdk.validateMetadata({ ["é".repeat(32)]: 1 }).ok, true); // 64 UTF-8 bytes
  assert.equal(sdk.validateMetadata({ ["é".repeat(33)]: 1 }).ok, false); // 66 UTF-8 bytes

  const maxKeys = {};
  for (let i = 0; i < 64; i += 1) {
    maxKeys[`k${String(i).padStart(2, "0")}`] = i;
  }
  assert.equal(sdk.validateMetadata(maxKeys).ok, true);
  const tooManyKeys = Object.assign({}, maxKeys, { extra: 1 });
  assert.equal(sdk.validateMetadata(tooManyKeys).ok, false);

  // array bounds
  assert.equal(sdk.validateMetadata({ a: new Array(64).fill(1) }).ok, true);
  assert.equal(sdk.validateMetadata({ a: new Array(65).fill(1) }).ok, false);

  // depth 6 valid, 7 invalid: top-level object is depth 1
  const depth = (n) => {
    let value = 1;
    for (let i = 1; i < n; i += 1) {
      value = { x: value };
    }
    return value;
  };
  assert.equal(sdk.validateMetadata(depth(7)).ok, true);
  assert.equal(sdk.validateMetadata(depth(8)).ok, false);
  assert.equal(sdk.validateMetadataRawJson('{"a":{"b":{"c":{"d":{"e":{"f":1}}}}}}').ok, true);
  assert.equal(sdk.validateMetadataRawJson('{"a":{"b":{"c":{"d":{"e":{"f":{"g":1}}}}}}}').ok, false);

  // node budget: top-level object + 2 arrays + 125 scalars = 128; 129 fails
  const nodesExact = {
    a: new Array(63).fill(1),
    b: new Array(62).fill(1),
  };
  assert.equal(sdk.validateMetadata(nodesExact).ok, true);
  const nodesOver = {
    a: new Array(63).fill(1),
    b: new Array(63).fill(1),
  };
  assert.equal(sdk.validateMetadata(nodesOver).ok, false);

  // canonical byte bound 4096 vs 4097
  const prefix = '{"a":"';
  const suffix = '"}';
  const overhead = prefix.length + suffix.length;
  const exact = sdk.validateMetadata({ a: "x".repeat(4096 - overhead) });
  assert.equal(exact.ok, true);
  assert.equal(exact.byteLength, 4096);
  const over = sdk.validateMetadata({ a: "x".repeat(4097 - overhead) });
  assert.equal(over.ok, false);

  assert.throws(() => sdk.canonicalizeMetadata({ a: null, b: undefined }), (error) =>
    sdk.isValidationError(error),
  );
});

test("parseRfc3339Micros handles proleptic Gregorian microsecond timestamps exactly", () => {
  const epoch = sdk.parseRfc3339Micros("1970-01-01T00:00:00.000000Z");
  assert.deepEqual(epoch, { epochSeconds: 0, micros: 0, epochMs: 0, epochUs: 0 });

  const year1 = sdk.parseRfc3339Micros("0001-01-01T00:00:00.000000Z");
  assert.equal(year1.epochSeconds, -62135596800);
  assert.equal(year1.micros, 0);
  assert.equal(year1.epochMs, -62135596800000);
  assert.equal(year1.epochUs, null);

  const year99 = sdk.parseRfc3339Micros("0099-12-31T23:59:59.999999Z");
  assert.notEqual(year99, null);
  assert.equal(year99.micros, 999999);
  assert.equal(year99.epochUs, null);

  const leap2024 = sdk.parseRfc3339Micros("2024-02-29T12:34:56.123456Z");
  assert.equal(leap2024.epochSeconds, 1709210096);
  assert.equal(leap2024.micros, 123456);
  assert.equal(leap2024.epochMs, 1709210096123);
  assert.equal(leap2024.epochUs, 1709210096123456);

  const date2026 = sdk.parseRfc3339Micros("2026-12-04T12:00:00.000000Z");
  assert.equal(date2026.epochSeconds, Date.UTC(2026, 11, 4, 12, 0, 0) / 1000);
  assert.equal(date2026.epochUs, date2026.epochSeconds * 1000000);

  const year9999 = sdk.parseRfc3339Micros("9999-12-31T23:59:59.999999Z");
  assert.equal(year9999.epochSeconds, 253402300799);
  assert.equal(year9999.micros, 999999);
  assert.equal(year9999.epochUs, null);

  for (const bad of [
    "2026-02-30T00:00:00.000000Z",
    "2025-02-29T00:00:00.000000Z",
    "2024-02-30T00:00:00.000000Z",
    "2026-13-01T00:00:00.000000Z",
    "2026-00-01T00:00:00.000000Z",
    "2026-01-00T00:00:00.000000Z",
    "2026-01-01T24:00:00.000000Z",
    "2026-01-01T23:60:00.000000Z",
    "2026-01-01T23:59:60.000000Z",
    "0000-01-01T00:00:00.000000Z",
    "2026-12-04T12:00:00+08:00",
    "2026-12-04T12:00:00.123Z",
    "2026-12-04T12:00:00.1234567Z",
    "2026-12-04T12:00:00Z",
    "2026-12-04t12:00:00.000000Z",
    "2026-12-04T12:00:00.000000z",
    "2026-12-04 12:00:00.000000Z",
    " 2026-12-04T12:00:00.000000Z",
    "2026-12-04T12:00:00.00000aZ",
  ]) {
    assert.equal(sdk.parseRfc3339Micros(bad), null, `expected invalid: ${bad}`);
  }

  const a = sdk.parseRfc3339Micros("2026-12-04T12:00:00.000000Z");
  const b = sdk.parseRfc3339Micros("2026-12-04T12:00:35.000000Z");
  const c = sdk.parseRfc3339Micros("2026-12-04T12:00:35.000001Z");
  assert.equal(sdk.compareTimestamps(a, b) < 0, true);
  assert.equal(sdk.compareTimestamps(b, c) < 0, true);
  assert.equal(sdk.isWithinWindowMicros(b, a, 35000000), true);
  assert.equal(sdk.isWithinWindowMicros(a, b, 35000000), true);
  assert.equal(sdk.isWithinWindowMicros(c, a, 35000000), false);
  const thirtyFive = sdk.parseRfc3339Micros("2026-12-04T12:00:35.000000Z");
  assert.equal(sdk.isWithinWindowMicros(a, thirtyFive, 35000000), true);
  const justOver = sdk.parseRfc3339Micros("2026-12-04T12:00:34.999999Z");
  assert.equal(sdk.isWithinWindowMicros(justOver, thirtyFive, 35000000), true);
  const justOutside = sdk.parseRfc3339Micros("2026-12-04T11:59:59.999999Z");
  assert.equal(sdk.isWithinWindowMicros(justOutside, thirtyFive, 35000000), false);
  assert.equal(sdk.isWithinWindowMicros(year1, year9999, 35000000), false);
  assert.equal(sdk.isWithinWindowMicros(year9999, year1, 35000000), false);
});

test("decodeUntrustedJwtClaims validates header, payload bounds and optional claims", () => {
  const token = makeJwt({
    payload: { aud: "audience-extra", scope: "" },
  });
  const claims = sdk.decodeUntrustedJwtClaims(token);
  assert.equal(claims.alg, "EdDSA");
  assert.equal(claims.typ, "messaging+jwt");
  assert.equal(claims.sub, "alice");
  assert.equal(claims.exp - claims.iat, 300);
  assert.equal(claims.iss, "issuer");
  assert.equal(claims.app, "app");
  assert.equal(claims.kind, "human");
  assert.equal(claims.scope, "");
  assert.equal(claims.header.alg, "EdDSA");
  assert.equal(claims.payload.sub, "alice");
  assert.equal(claims.claims, claims.payload);

  const minimal = makeJwt({
    payload: { iss: undefined, app: undefined, kind: undefined, scope: undefined },
  });
  // JSON.stringify drops undefined optional keys.
  assert.equal(sdk.decodeUntrustedJwtClaims(minimal).sub, "alice");

  const badTokens = [
    "",
    "abc",
    "a.b",
    "a.b.c.d",
    `${token}.extra`,
    "!!!.e30.c2ln",
    makeJwt({ header: { alg: "RS256" } }),
    makeJwt({ header: { typ: "JWT" } }),
    makeJwt({ payloadText: Buffer.from('{"sub":"a","iat":1,"exp":301,"sub":"b"}').toString("base64url") }),
    makeJwt({ payloadText: Buffer.from('{"sub":"a","iat":1,"exp":301.0}').toString("base64url") }),
    makeJwt({ payloadText: Buffer.from('{"sub":"a","iat":1,"exp":9007199254740992}').toString("base64url") }),
    makeJwt({ lifetimeSeconds: 0 }),
    makeJwt({ lifetimeSeconds: 601 }),
    makeJwt({ payload: { sub: 5 } }),
    makeJwt({ payload: { sub: "" } }),
    makeJwt({ payload: { iss: 9 } }),
    makeJwt({ payload: { app: null } }),
    makeJwt({ payload: { kind: "robot" } }),
    makeJwt({ payload: { scope: 5 } }),
  ];
  for (const bad of badTokens) {
    assert.throws(
      () => sdk.decodeUntrustedJwtClaims(bad),
      (error) => sdk.isTokenShapeError(error),
      `expected TokenShapeError for ${bad}`,
    );
  }
});

test("parseStrictJson rejects duplicates, unsafe integers and fractional tokens", () => {
  assert.deepEqual(sdk.parseStrictJson('{"a":[1,2,{"b":"x\\n\\u00e9"}]}'), {
    a: [1, 2, { b: "x\né" }],
  });
  assert.equal(sdk.parseStrictJson("9007199254740991"), 9007199254740991);
  assert.equal(sdk.parseStrictJson("-9007199254740991"), -9007199254740991);

  for (const raw of [
    '{"a":1,"a":2}',
    '{"a":1.0}',
    '{"a":1e2}',
    '{"a":1.5}',
    '{"a":01}',
    '{"a":NaN}',
    '{"a":+1}',
    '{"a":"\\uD800"}',
    '{"a":"\\uDC00"}',
    '{"a":"\\uD83D\\uDE00"}',
  ]) {
    if (raw === '{"a":"\\uD83D\\uDE00"}') {
      assert.deepEqual(sdk.parseStrictJson(raw), { a: "😀" });
      continue;
    }
    assert.throws(
      () => sdk.parseStrictJson(raw),
      (error) => sdk.isProtocolError(error) && error.code === "invalid_response",
      `expected invalid_response for ${raw}`,
    );
  }

  for (const raw of ["9007199254740992", "-9007199254740992", "9223372036854775807", '{"a":9007199254740992}']) {
    assert.throws(
      () => sdk.parseStrictJson(raw),
      (error) => sdk.isProtocolError(error) && error.code === "unsafe_integer",
      `expected unsafe_integer for ${raw}`,
    );
  }

  assert.throws(() => sdk.parseStrictJson('{"a":1} trailing'), (error) => sdk.isProtocolError(error));

  const proto = sdk.parseStrictJson('{"__proto__":{"polluted":true}}');
  assert.equal(Object.prototype.polluted, undefined);
  assert.equal(Object.prototype.hasOwnProperty.call(proto, "__proto__"), true);
});

test("branded error classes and guards work across ESM and CJS builds", async () => {
  const esm = await loadSdk("esm");
  const cjs = await loadSdk("cjs");
  for (const [producer, consumer] of [
    [esm.sdk, cjs.sdk],
    [cjs.sdk, esm.sdk],
  ]) {
    const cases = [
      ["messaging", new producer.MessagingError(409, "key_conflict"), "isMessagingError"],
      ["protocol", new producer.ProtocolError("unsafe_integer"), "isProtocolError"],
      ["transport", new producer.TransportError("timeout", new Error("x")), "isTransportError"],
      [
        "ws",
        new producer.WebSocketClosedError(4403, "not authorized", { opened: true }),
        "isWebSocketClosedError",
      ],
      ["gap", new producer.SyncGapError("gap"), "isSyncGapError"],
      ["cursor", new producer.CursorAheadError(5, 2), "isCursorAheadError"],
      ["reentrancy", new producer.ReentrancyError(), "isReentrancyError"],
      ["shape", new producer.TokenShapeError(), "isTokenShapeError"],
      ["unavailable", new producer.TokenUnavailableError(new Error("down")), "isTokenUnavailableError"],
      ["stale", new producer.StaleTokenError(), "isStaleTokenError"],
      ["auth", new producer.AuthRejectedError(3), "isAuthRejectedError"],
      ["disposed", new producer.DisposedError(), "isDisposedError"],
      ["validation", new producer.ValidationError("bad"), "isValidationError"],
    ];
    for (const [label, error, guard] of cases) {
      assert.equal(error[Symbol.for("campusly.messaging.error")], true, label);
      assert.equal(consumer[guard](error), true, `${label} via ${guard}`);
      assert.equal(typeof error.name, "string");
    }
    const httpError = new producer.MessagingError(404, "unavailable");
    assert.equal(httpError.status, 404);
    assert.equal(httpError.code, "unavailable");
    assert.equal(consumer.isMessagingError(new producer.ProtocolError("x")), false);
    assert.equal(consumer.isProtocolError(httpError), false);
    assert.equal(consumer.isMessagingError(new Error("plain")), false);
    assert.equal(consumer.isMessagingError(null), false);
    const transportError = new producer.TransportError("network", "cause");
    assert.equal(consumer.isTransportError(transportError), true);
    assert.equal(transportError.cause, "cause");
  }
  const wsErr = new esm.sdk.WebSocketClosedError(4401, "auth", { opened: false, staleToken: true });
  assert.equal(wsErr.code, 4401);
  assert.equal(wsErr.reason, "auth");
  assert.equal(wsErr.opened, false);
  assert.equal(wsErr.staleToken, true);
  assert.equal(wsErr.terminal, false);
});

test("cancel source, client key generation and default clock surface", async () => {
  const source = sdk.createCancelSource();
  assert.equal(source.signal.cancelled, false);
  let calls = 0;
  const unsubscribe = source.signal.onCancel(() => {
    calls += 1;
  });
  source.cancel("why");
  source.cancel("again");
  assert.equal(source.signal.cancelled, true);
  assert.equal(source.signal.reason, "why");
  assert.equal(calls, 1);
  unsubscribe();
  let late = 0;
  source.signal.onCancel(() => {
    late += 1;
  });
  assert.equal(late, 1);

  const clock = new FakeClock({ random: 0.25, wall: 12345 });
  const key = sdk.newClientKey("Send.1", clock);
  assert.match(key, /^[A-Za-z0-9._-]{1,128}$/);
  assert.equal(key.startsWith("Send.1-"), true);
  const key2 = sdk.newClientKey(undefined, clock);
  assert.match(key2, /^[A-Za-z0-9._-]{1,128}$/);
  assert.notEqual(key, key2);
  const longKey = sdk.newClientKey("x".repeat(300), clock);
  assert.equal(longKey.length <= 128, true);
  assert.match(longKey, /^[A-Za-z0-9._-]{1,128}$/);

  assert.equal(typeof sdk.defaultClock.monotonicMs(), "number");
  assert.equal(typeof sdk.defaultClock.wallNowMs(), "number");
  assert.equal(typeof sdk.defaultClock.random(), "number");
  const handle = sdk.defaultClock.setTimer(() => undefined, 10000);
  sdk.defaultClock.clearTimer(handle);
});
