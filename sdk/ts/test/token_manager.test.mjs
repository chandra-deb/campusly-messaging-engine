import assert from "node:assert/strict";
import test from "node:test";
import { loadSdk, FakeClock, makeJwt, flushMicrotasks } from "./_test_helpers.mjs";

const { sdk } = await loadSdk();

function token(overrides = {}) {
  return makeJwt(overrides);
}

test("TokenManager anchors expiry monotonically before calling the provider", async () => {
  const clock = new FakeClock({ start: 1000000, wall: 1700000000000, random: 0.5 });
  let resolveProvider;
  let calls = 0;
  const manager = new sdk.TokenManager({
    clock,
    skewSafetyMs: 2000,
    refreshLeadMs: 5000,
    minValidityMs: 1000,
    provider: () => {
      calls += 1;
      if (calls === 1) {
        return new Promise((resolve) => {
          resolveProvider = resolve;
        });
      }
      return Promise.resolve({ token: token({ now: 2000, lifetimeSeconds: 10 }), expiresIn: 10 });
    },
  });
  try {
    const firstPromise = manager.getToken();
    assert.equal(calls, 1);
    // Provider latency and a hostile wall-clock jump must not move the monotonic anchor.
    clock.advance(4000);
    clock.wall += 3600000;
    resolveProvider({ token: token({ now: 1000, lifetimeSeconds: 10 }), expiresIn: 10 });
    const first = await firstPromise;
    assert.equal(first, token({ now: 1000, lifetimeSeconds: 10 }));
    // Anchor 1000000 + 10000 - 2000 = 1008000; refreshAt = 1003000.
    // At now 1004000 we are past refreshAt, so a cached getToken kicks off refresh.
    const cached = await manager.getToken();
    assert.equal(cached, first);
    assert.equal(calls, 2);
    await flushMicrotasks();
    const refreshed = await manager.getToken();
    assert.equal(refreshed, token({ now: 2000, lifetimeSeconds: 10 }));
  } finally {
    manager.dispose();
  }
});

test("TokenManager performs single-flight proactive background refresh", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  let calls = 0;
  let releaseSecond;
  const firstToken = token({ now: 0, lifetimeSeconds: 10 });
  const secondToken = token({ now: 10, lifetimeSeconds: 10 });
  const manager = new sdk.TokenManager({
    clock,
    skewSafetyMs: 0,
    refreshLeadMs: 5000,
    minValidityMs: 1000,
    provider: () => {
      calls += 1;
      if (calls === 1) {
        return { token: firstToken, expiresIn: 10 };
      }
      if (calls === 2) {
        return new Promise((resolve) => {
          releaseSecond = resolve;
        });
      }
      throw new Error("unexpected extra provider call");
    },
  });
  try {
    assert.equal(await manager.getToken(), firstToken);
    assert.equal(calls, 1);
    // expiresAt = 10000, refreshAt = 5000; timer fires at refreshAt.
    clock.advance(5000);
    await flushMicrotasks();
    assert.equal(calls, 2);
    assert.equal(await manager.getToken(), firstToken);
    assert.equal(await manager.getToken(), firstToken);
    assert.equal(calls, 2, "background refresh must be single-flight");
    releaseSecond({ token: secondToken, expiresIn: 10 });
    await flushMicrotasks();
    assert.equal(await manager.getToken(), secondToken);
    assert.equal(calls, 2);
  } finally {
    manager.dispose();
  }
});

test("TokenManager single-flight join awaits one refresh for concurrent expiry callers", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const firstToken = token({ now: 0, lifetimeSeconds: 6 });
  const secondToken = token({ now: 10, lifetimeSeconds: 6 });
  let calls = 0;
  let release;
  const manager = new sdk.TokenManager({
    clock,
    skewSafetyMs: 0,
    refreshLeadMs: 1000,
    minValidityMs: 1000,
    provider: () => {
      calls += 1;
      if (calls === 1) {
        return { token: firstToken, expiresIn: 6 };
      }
      return new Promise((resolve) => {
        release = resolve;
      });
    },
  });
  try {
    assert.equal(await manager.getToken(), firstToken);
    // expiresAt = 6000, refreshAt = 5000, expiryFloor = 5000.
    clock.advance(5500);
    const p1 = manager.getToken();
    const p2 = manager.getToken();
    assert.equal(calls, 2);
    release({ token: secondToken, expiresIn: 6 });
    assert.deepEqual(await Promise.all([p1, p2]), [secondToken, secondToken]);
    assert.equal(calls, 2);
  } finally {
    manager.dispose();
  }
});

test("TokenManager preserves degraded continuity through issuer outage until 5s floor", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const firstToken = token({ now: 0, lifetimeSeconds: 30 });
  let calls = 0;
  let refreshErrors = 0;
  const manager = new sdk.TokenManager({
    clock,
    skewSafetyMs: 0,
    refreshLeadMs: 10000,
    minValidityMs: 10000,
    provider: () => {
      calls += 1;
      if (calls === 1) {
        return { token: firstToken, expiresIn: 30 };
      }
      return Promise.reject(new Error("issuer outage"));
    },
    onRefreshError: () => {
      refreshErrors += 1;
    },
  });
  try {
    assert.equal(await manager.getToken(), firstToken);
    // expiresAt = 30000, refreshAt = 20000, expiryFloor = 20000, floor = 25000.
    clock.advance(22000);
    const degraded = await manager.getToken({ minValidityMs: 10000 });
    assert.equal(degraded, firstToken);
    assert.equal(calls, 2);
    assert.equal(refreshErrors, 1);

    clock.advance(4000); // now 26000, past the 5-second expiry floor
    await assert.rejects(
      () => manager.getToken({ minValidityMs: 10000 }),
      (error) => sdk.isTokenUnavailableError(error) && error.cause instanceof Error,
    );
  } finally {
    manager.dispose();
  }
});

test("TokenManager degrades when no cached token exists", async () => {
  const clock = new FakeClock({ start: 0 });
  const manager = new sdk.TokenManager({
    clock,
    provider: async () => {
      throw new Error("offline");
    },
  });
  try {
    await assert.rejects(
      () => manager.getToken(),
      (error) => sdk.isTokenUnavailableError(error),
    );
  } finally {
    manager.dispose();
  }
});

test("TokenManager CAS invalidate, rejected ring and StaleTokenError", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const t1 = token({ now: 0, lifetimeSeconds: 60 });
  const t2 = token({ now: 1, lifetimeSeconds: 60 });
  let mode = "sequence";
  let index = 0;
  const tokens = [t1, t2];
  const manager = new sdk.TokenManager({
    clock,
    provider: () => {
      if (mode === "repeat") {
        return { token: t1, expiresIn: 60 };
      }
      if (mode === "rejectedString") {
        return { token: "rejected-token", expiresIn: 60 };
      }
      const next = tokens[index];
      index += 1;
      return { token: next, expiresIn: 60 };
    },
  });
  try {
    assert.equal(await manager.getToken(), t1);
    assert.equal(manager.invalidate("not-current"), false);
    assert.equal(manager.isRejected("not-current"), true);
    assert.equal(await manager.getToken(), t1, "CAS mismatch leaves current token");
    assert.equal(manager.invalidate(t1), true);
    assert.equal(manager.isRejected(t1), true);
    assert.equal(manager.invalidate(t1), false);
    assert.equal(await manager.getToken(), t2);

    manager.invalidate(t2);
    mode = "repeat";
    await assert.rejects(
      () => manager.getToken({ forceRefresh: true, reason: "rejected" }),
      (error) => sdk.isStaleTokenError(error),
    );

    manager.invalidate("rejected-token");
    mode = "rejectedString";
    await assert.rejects(
      () => manager.getToken({ forceRefresh: true, reason: "rejected" }),
      (error) => sdk.isStaleTokenError(error),
    );
  } finally {
    manager.dispose();
  }

  const ringClock = new FakeClock({ start: 0 });
  const ringManager = new sdk.TokenManager({
    clock: ringClock,
    provider: () => ({ token: token({ now: 0 }), expiresIn: 60 }),
  });
  try {
    for (let i = 1; i <= 9; i += 1) {
      ringManager.invalidate(`tok-${i}`);
    }
    assert.equal(ringManager.isRejected("tok-1"), false);
    assert.equal(ringManager.isRejected("tok-2"), true);
    assert.equal(ringManager.isRejected("tok-9"), true);
  } finally {
    ringManager.dispose();
  }
});

test("TokenManager enforces expected claims and token shape validation", async () => {
  const clock = new FakeClock({ start: 0 });
  const valid = token({ payload: { sub: "alice", app: "app-1", iss: "issuer-1" } });
  const make = (options) => new sdk.TokenManager(Object.assign({ clock, provider: () => valid }, options));

  const wrongSub = make({ expectedSub: "bob" });
  await assert.rejects(() => wrongSub.getToken(), (error) => sdk.isTokenShapeError(error));
  wrongSub.dispose();

  const wrongApp = make({ expectedApp: "app-2" });
  await assert.rejects(() => wrongApp.getToken(), (error) => sdk.isTokenShapeError(error));
  wrongApp.dispose();

  const wrongIssuer = make({ expectedIssuer: "issuer-2" });
  await assert.rejects(() => wrongIssuer.getToken(), (error) => sdk.isTokenShapeError(error));
  wrongIssuer.dispose();

  const good = make({ expectedSub: "alice", expectedApp: "app-1", expectedIssuer: "issuer-1" });
  assert.equal(await good.getToken(), valid);
  good.dispose();

  const badExpires = new sdk.TokenManager({
    clock,
    provider: () => ({ token: valid, expiresIn: -1 }),
  });
  await assert.rejects(() => badExpires.getToken(), (error) => sdk.isTokenShapeError(error));
  badExpires.dispose();

  const malformed = new sdk.TokenManager({
    clock,
    provider: () => "not-a-jwt",
  });
  await assert.rejects(() => malformed.getToken(), (error) => sdk.isTokenShapeError(error));
  malformed.dispose();

  const millisecondExpires = new sdk.TokenManager({
    clock,
    provider: () => ({ token: valid, expiresIn: 600000 }),
  });
  await assert.rejects(() => millisecondExpires.getToken(), (error) => sdk.isTokenShapeError(error));
  millisecondExpires.dispose();

  let clampCalls = 0;
  const clamped = new sdk.TokenManager({
    clock,
    skewSafetyMs: 0,
    refreshLeadMs: 500,
    minValidityMs: 5000,
    provider: () => {
      clampCalls += 1;
      return { token: valid, expiresIn: 500 };
    },
  });
  assert.equal(await clamped.getToken(), valid);
  assert.equal(clampCalls, 1);
  // JWT claims lifetime is 300s, so expiresIn=500 must clamp to 300s:
  // at 299999ms the token is inside the 5s expiry floor and refreshes.
  clock.advance(299999);
  const refreshed = await clamped.getToken();
  assert.equal(refreshed, valid);
  assert.equal(clampCalls, 2);
  clamped.dispose();
});

test("TokenManager dispose cancels in-flight refreshes and rejects waiters", async () => {
  const clock = new FakeClock({ start: 0 });
  let context = null;
  const manager = new sdk.TokenManager({
    clock,
    provider: (ctx) => {
      context = ctx;
      return new Promise(() => undefined);
    },
  });
  const p1 = manager.getToken();
  const p2 = manager.getToken();
  await flushMicrotasks();
  assert.notEqual(context, null);
  assert.equal(context.signal.cancelled, false);
  assert.equal(context.reason, "initial");
  manager.dispose();
  assert.equal(context.signal.cancelled, true);
  await assert.rejects(() => p1, (error) => sdk.isDisposedError(error));
  await assert.rejects(() => p2, (error) => sdk.isDisposedError(error));
  await assert.rejects(() => manager.getToken(), (error) => sdk.isDisposedError(error));
  assert.equal(clock.pendingTimerCount(), 0);
});

test("TokenManager schedules retry backoff after background failure and recovers", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const firstToken = token({ now: 0, lifetimeSeconds: 10 });
  const secondToken = token({ now: 20, lifetimeSeconds: 10 });
  let calls = 0;
  const manager = new sdk.TokenManager({
    clock,
    skewSafetyMs: 0,
    refreshLeadMs: 5000,
    minValidityMs: 1000,
    backgroundRetryMinMs: 1000,
    backgroundRetryMaxMs: 30000,
    provider: () => {
      calls += 1;
      if (calls === 1) {
        return { token: firstToken, expiresIn: 10 };
      }
      if (calls === 2) {
        throw new Error("temporary outage");
      }
      return { token: secondToken, expiresIn: 10 };
    },
  });
  try {
    assert.equal(await manager.getToken(), firstToken);
    clock.advance(5000);
    await flushMicrotasks();
    assert.equal(calls, 2);
    // First equal-jitter backoff caps at 2s; random 0.5 gives a 1500ms delay.
    clock.advance(1499);
    await flushMicrotasks();
    assert.equal(calls, 2);
    clock.advance(1);
    await flushMicrotasks();
    assert.equal(calls, 3);
    assert.equal(await manager.getToken(), secondToken);
  } finally {
    manager.dispose();
  }
});

test("TokenManager forceRefresh rejected never joins a pre-invalidation in-flight refresh", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const t1 = token({ now: 0, lifetimeSeconds: 60 });
  const t2 = token({ now: 1, lifetimeSeconds: 60 });
  const t3 = token({ now: 2, lifetimeSeconds: 60 });
  let releaseInitial;
  let calls = 0;
  const reasons = [];
  const manager = new sdk.TokenManager({
    clock,
    provider: (ctx) => {
      calls += 1;
      reasons.push(ctx.reason);
      if (calls === 1) {
        return { token: t1, expiresIn: 60 };
      }
      if (calls === 2) {
        return new Promise((resolve) => {
          releaseInitial = resolve;
        });
      }
      return { token: t3, expiresIn: 60 };
    },
  });
  try {
    assert.equal(await manager.getToken(), t1);
    const forced = manager.getToken({ forceRefresh: true, reason: "forced" });
    await flushMicrotasks();
    assert.equal(calls, 2);
    manager.invalidate(t1);
    const rejected = manager.getToken({ forceRefresh: true, reason: "rejected" });
    await flushMicrotasks();
    assert.equal(calls, 2, "must wait for the stale-generation flight instead of joining it");
    releaseInitial({ token: t2, expiresIn: 60 });
    assert.equal(await rejected, t3);
    assert.equal(await forced, t2);
    assert.equal(calls, 3);
    assert.equal(reasons[2], "rejected");
  } finally {
    manager.dispose();
  }
});

test("TokenManager retries with reason rejected when a joined flight yields a rejected token", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const t1 = token({ now: 0, lifetimeSeconds: 60 });
  const t2 = token({ now: 1, lifetimeSeconds: 60 });
  let releaseSecond;
  let calls = 0;
  const reasons = [];
  const manager = new sdk.TokenManager({
    clock,
    provider: (ctx) => {
      calls += 1;
      reasons.push(ctx.reason);
      if (calls === 1) {
        return { token: t1, expiresIn: 60 };
      }
      if (calls === 2) {
        return new Promise((resolve) => {
          releaseSecond = resolve;
        });
      }
      return { token: t2, expiresIn: 60 };
    },
  });
  try {
    assert.equal(await manager.getToken(), t1);
    manager.invalidate(t1);
    const pending = manager.getToken();
    await flushMicrotasks();
    assert.equal(calls, 2);
    const rejected = manager.getToken({ forceRefresh: true, reason: "rejected" });
    await flushMicrotasks();
    assert.equal(calls, 2, "same-generation forceRefresh joins the in-flight flight");
    releaseSecond({ token: t1, expiresIn: 60 });
    assert.equal(await rejected, t2);
    assert.equal(calls, 3);
    assert.equal(reasons[2], "rejected");
    await assert.rejects(() => pending, (error) => sdk.isStaleTokenError(error));
  } finally {
    manager.dispose();
  }
});

test("TokenManager providerTimeoutMs bounds hung providers and caller signals abort only the waiter", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  const firstToken = token({ now: 0, lifetimeSeconds: 30 });
  let calls = 0;
  let lastContext = null;
  const manager = new sdk.TokenManager({
    clock,
    skewSafetyMs: 0,
    refreshLeadMs: 15000,
    minValidityMs: 20000,
    providerTimeoutMs: 1000,
    backgroundRetryMinMs: 1000000,
    backgroundRetryMaxMs: 1000000,
    provider: (ctx) => {
      calls += 1;
      lastContext = ctx;
      if (calls === 1) {
        return { token: firstToken, expiresIn: 30 };
      }
      return new Promise(() => undefined);
    },
  });
  try {
    assert.equal(await manager.getToken(), firstToken);
    // expiresAt = 30000, refreshAt = 15000, 5s floor = 25000, expiryFloor = 10000.
    clock.advance(15000);
    let settled = false;
    const pending = manager.getToken();
    pending.then(
      () => {
        settled = true;
      },
      () => {
        settled = true;
      },
    );
    await flushMicrotasks();
    assert.equal(calls, 2);
    clock.advance(999);
    await flushMicrotasks();
    assert.equal(settled, false);
    clock.advance(1);
    assert.equal(await pending, firstToken);
    assert.equal(settled, true);
    assert.equal(lastContext.signal.cancelled, true);

    // Past expiry the bounded timeout fails cleanly instead of hanging.
    clock.advance(15000);
    const expired = manager.getToken({ forceRefresh: true });
    await flushMicrotasks();
    assert.equal(calls, 3);
    clock.advance(1000);
    await assert.rejects(
      () => expired,
      (error) => sdk.isTokenUnavailableError(error) && error.cause instanceof Error,
    );
  } finally {
    manager.dispose();
  }

  const signalClock = new FakeClock({ start: 0, random: 0.5 });
  const sharedToken = token({ now: 0, lifetimeSeconds: 60 });
  let releaseShared;
  let sharedCalls = 0;
  let sharedContext = null;
  const sharedManager = new sdk.TokenManager({
    clock: signalClock,
    provider: (ctx) => {
      sharedCalls += 1;
      sharedContext = ctx;
      return new Promise((resolve) => {
        releaseShared = resolve;
      });
    },
  });
  try {
    const source = sdk.createCancelSource();
    const cancelledWaiter = sharedManager.getToken({ signal: source.signal });
    const liveWaiter = sharedManager.getToken();
    await flushMicrotasks();
    assert.equal(sharedCalls, 1);
    source.cancel("caller gone");
    await assert.rejects(
      () => cancelledWaiter,
      (error) => sdk.isTransportError(error) && error.kind === "cancelled",
    );
    assert.equal(sharedContext.signal.cancelled, false);
    releaseShared({ token: sharedToken, expiresIn: 60 });
    assert.equal(await liveWaiter, sharedToken);
    assert.equal(sharedCalls, 1);
  } finally {
    sharedManager.dispose();
  }
});

test("TokenManager enforces retry backoff across repeated getToken calls during an outage", async () => {
  const clock = new FakeClock({ start: 0, random: 0.5 });
  let calls = 0;
  const manager = new sdk.TokenManager({
    clock,
    provider: () => {
      calls += 1;
      return Promise.reject(new Error("issuer outage"));
    },
  });
  try {
    await assert.rejects(() => manager.getToken(), (error) => sdk.isTokenUnavailableError(error));
    assert.equal(calls, 1);
    for (let i = 0; i < 49; i += 1) {
      await assert.rejects(
        () => manager.getToken(),
        (error) => sdk.isTokenUnavailableError(error),
      );
    }
    assert.equal(calls, 1, "repeated getToken calls must not re-hit the provider during backoff");
    // Attempt 0 retry delay is 2s cap with equal jitter at 0.5 => 1500ms.
    clock.advance(1499);
    await assert.rejects(() => manager.getToken(), (error) => sdk.isTokenUnavailableError(error));
    assert.equal(calls, 1);
    clock.advance(1);
    await assert.rejects(() => manager.getToken(), (error) => sdk.isTokenUnavailableError(error));
    assert.equal(calls, 2);
  } finally {
    manager.dispose();
  }
});
