import type { CancelSignal, Clock } from "./clock.js";
import { createCancelSource, defaultClock } from "./clock.js";
import {
  DisposedError,
  StaleTokenError,
  TokenShapeError,
  TokenUnavailableError,
  TransportError,
} from "./errors.js";
import { decodeUntrustedJwtClaims } from "./jwt.js";
import type { UntrustedJwtClaims } from "./jwt.js";

const TOKEN_MANAGER_BRAND = Symbol.for("campusly.messaging.tokenManager");

export interface TokenProviderContext {
  readonly signal: CancelSignal;
  readonly reason: string;
}

export type TokenProviderResult =
  | string
  | {
      readonly token: string;
      readonly expiresIn?: number | undefined;
    };

export type TokenProvider = (
  context: TokenProviderContext,
) => TokenProviderResult | Promise<TokenProviderResult>;

export interface TokenManagerOptions {
  readonly provider: TokenProvider;
  readonly clock?: Clock | undefined;
  readonly expectedSub?: string | undefined;
  readonly expectedApp?: string | undefined;
  readonly expectedIssuer?: string | undefined;
  readonly skewSafetyMs?: number | undefined;
  readonly refreshLeadMs?: number | undefined;
  readonly jitterRatio?: number | undefined;
  readonly minValidityMs?: number | undefined;
  readonly backgroundRetryMinMs?: number | undefined;
  readonly backgroundRetryMaxMs?: number | undefined;
  readonly providerTimeoutMs?: number | undefined;
  readonly onRefreshError?: ((error: unknown) => void) | undefined;
}

export interface GetTokenOptions {
  readonly forceRefresh?: boolean | undefined;
  readonly minValidityMs?: number | undefined;
  readonly reason?: string | undefined;
  readonly signal?: CancelSignal | undefined;
}

interface TokenRecord {
  readonly token: string;
  readonly claims: UntrustedJwtClaims;
  readonly lifetimeMs: number;
  readonly expiresAtMonoMs: number;
  readonly refreshAtMonoMs: number;
}

interface RefreshFlight {
  readonly promise: Promise<TokenRecord>;
  readonly resolve: (record: TokenRecord) => void;
  readonly reject: (error: unknown) => void;
  readonly cancel: ReturnType<typeof createCancelSource>;
  readonly startedMonoMs: number;
  readonly reason: string;
  readonly rejectionEpochAtStart: number;
  readonly invalidationGenAtStart: number;
  settled: boolean;
  timerArmed: boolean;
  timerHandle: unknown;
}

function isStaleFailure(error: unknown): boolean {
  return error instanceof StaleTokenError || isStaleError(error);
}

function isTokenManagerBranded(value: unknown): boolean {
  if (value === null || typeof value !== "object") {
    return false;
  }
  const record = value as { [key: PropertyKey]: unknown };
  return record[TOKEN_MANAGER_BRAND] === true;
}

interface TokenManagerLike {
  getToken(options?: GetTokenOptions): Promise<string>;
  invalidate(token: string): boolean;
  isRejected(token: string): boolean;
}

export function isTokenManager(value: unknown): value is TokenManager {
  if (!isTokenManagerBranded(value)) {
    return false;
  }
  const candidate = value as unknown as TokenManagerLike;
  return (
    typeof candidate.getToken === "function" &&
    typeof candidate.invalidate === "function" &&
    typeof candidate.isRejected === "function"
  );
}

function isDegradable(error: unknown): boolean {
  if (error instanceof TokenShapeError || error instanceof StaleTokenError || error instanceof DisposedError) {
    return false;
  }
  if (isStaleError(error) || isTokenShapeFailure(error) || isDisposedFailure(error)) {
    return false;
  }
  return true;
}

// Cross-module guards avoid instanceof dependence on a single module copy.
function symbolFlag(value: unknown, key: string): boolean {
  if (value === null || typeof value !== "object") {
    return false;
  }
  const record = value as { [key: PropertyKey]: unknown };
  return record[Symbol.for(key)] !== undefined;
}

function isStaleError(value: unknown): boolean {
  return symbolFlag(value, "campusly.messaging.error.kind") && errorKind(value) === "StaleTokenError";
}

function isTokenShapeFailure(value: unknown): boolean {
  return symbolFlag(value, "campusly.messaging.error.kind") && errorKind(value) === "TokenShapeError";
}

function isDisposedFailure(value: unknown): boolean {
  return symbolFlag(value, "campusly.messaging.error.kind") && errorKind(value) === "DisposedError";
}

function errorKind(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return "";
  }
  const record = value as { [key: PropertyKey]: unknown };
  const kind = record[Symbol.for("campusly.messaging.error.kind")];
  return typeof kind === "string" ? kind : "";
}

export class TokenManager {
  private readonly provider: TokenProvider;
  private readonly clock: Clock;
  private readonly expectedSub: string | undefined;
  private readonly expectedApp: string | undefined;
  private readonly expectedIssuer: string | undefined;
  private readonly skewSafetyMs: number;
  private readonly refreshLeadMs: number;
  private readonly jitterRatio: number;
  private readonly defaultMinValidityMs: number;
  private readonly retryMinMs: number;
  private readonly retryMaxMs: number;
  private readonly providerTimeoutMs: number;
  private readonly onRefreshError: ((error: unknown) => void) | undefined;

  private currentToken: string | null;
  private currentRecord: TokenRecord | null;
  private disposedFlag: boolean;
  private inFlight: RefreshFlight | null;
  private timerHandle: unknown;
  private timerArmed: boolean;
  private rejectedRing: string[];
  private backgroundAttempt: number;
  private rejectionEpoch: number;
  private lastRejectedRefreshEpoch: number;
  private invalidationGen: number;
  private nextRetryMonoMs: number;
  private lastRefreshError: unknown;

  constructor(options: TokenManagerOptions) {
    if (options === null || typeof options !== "object" || typeof options.provider !== "function") {
      throw new TokenShapeError("TokenManager requires a token provider function");
    }
    this.provider = options.provider;
    this.clock = options.clock === undefined ? defaultClock : options.clock;
    this.expectedSub = options.expectedSub;
    this.expectedApp = options.expectedApp;
    this.expectedIssuer = options.expectedIssuer;
    this.skewSafetyMs = options.skewSafetyMs === undefined ? 2000 : options.skewSafetyMs;
    this.refreshLeadMs = options.refreshLeadMs === undefined ? 90000 : options.refreshLeadMs;
    this.jitterRatio = options.jitterRatio === undefined ? 0 : options.jitterRatio;
    this.defaultMinValidityMs = options.minValidityMs === undefined ? 5000 : options.minValidityMs;
    this.retryMinMs = options.backgroundRetryMinMs === undefined ? 1000 : options.backgroundRetryMinMs;
    this.retryMaxMs = options.backgroundRetryMaxMs === undefined ? 30000 : options.backgroundRetryMaxMs;
    this.providerTimeoutMs =
      options.providerTimeoutMs === undefined ? 10000 : options.providerTimeoutMs;
    this.onRefreshError = options.onRefreshError;
    this.currentToken = null;
    this.currentRecord = null;
    this.disposedFlag = false;
    this.inFlight = null;
    this.timerHandle = null;
    this.timerArmed = false;
    this.rejectedRing = [];
    this.backgroundAttempt = 0;
    this.rejectionEpoch = 0;
    this.lastRejectedRefreshEpoch = -1;
    this.invalidationGen = 0;
    this.nextRetryMonoMs = 0;
    this.lastRefreshError = null;
    Object.defineProperty(this, TOKEN_MANAGER_BRAND, {
      value: true,
      enumerable: false,
      configurable: false,
      writable: false,
    });
  }

  get disposed(): boolean {
    return this.disposedFlag;
  }

  isRejected(token: string): boolean {
    for (let i = 0; i < this.rejectedRing.length; i += 1) {
      if (this.rejectedRing[i] === token) {
        return true;
      }
    }
    return false;
  }

  private rememberRejected(token: string): void {
    if (this.isRejected(token)) {
      return;
    }
    this.rejectedRing.push(token);
    if (this.rejectedRing.length > 8) {
      this.rejectedRing.shift();
    }
  }

  invalidate(token: string): boolean {
    const wasRejected = this.isRejected(token);
    this.rememberRejected(token);
    if (this.currentToken === token) {
      this.currentToken = null;
      this.currentRecord = null;
      this.clearTimer();
      this.rejectionEpoch += 1;
      this.invalidationGen += 1;
      return true;
    }
    if (!wasRejected) {
      this.invalidationGen += 1;
    }
    return false;
  }

  private clearTimer(): void {
    if (this.timerArmed) {
      this.clock.clearTimer(this.timerHandle);
      this.timerHandle = null;
      this.timerArmed = false;
    }
  }

  private armTimer(delayMs: number, callback: () => void): void {
    this.clearTimer();
    if (this.disposedFlag) {
      return;
    }
    const safeDelay = delayMs > 0 ? delayMs : 0;
    this.timerArmed = true;
    this.timerHandle = this.clock.setTimer(() => {
      this.timerHandle = null;
      this.timerArmed = false;
      if (this.disposedFlag) {
        return;
      }
      callback();
    }, safeDelay);
  }

  private scheduleRefreshTimer(record: TokenRecord): void {
    const now = this.clock.monotonicMs();
    const delay = record.refreshAtMonoMs - now;
    this.armTimer(delay, () => {
      this.backgroundRefresh("proactive");
    });
  }

  private nextRetryDelay(): number {
    const attempt = this.backgroundAttempt;
    const exponent = attempt + 1 > 20 ? 20 : attempt + 1;
    let cap = this.retryMaxMs;
    const scaled = this.retryMinMs * Math.pow(2, exponent);
    if (scaled < cap) {
      cap = scaled;
    }
    if (cap < this.retryMinMs) {
      cap = this.retryMinMs;
    }
    let r = this.clock.random();
    if (!(r >= 0 && r < 1)) {
      r = 0;
    }
    return cap / 2 + r * (cap / 2);
  }

  private scheduleRetryTimer(delay: number): void {
    if (this.disposedFlag) {
      return;
    }
    this.armTimer(delay, () => {
      this.backgroundRefresh("proactive");
    });
  }

  private backgroundRefresh(reason: string): void {
    if (this.disposedFlag || this.inFlight !== null) {
      return;
    }
    const flight = this.startRefresh(reason);
    flight.promise.then(
      () => undefined,
      () => undefined,
    );
  }

  private decodeProviderResult(
    startedMonoMs: number,
    result: TokenProviderResult,
  ): TokenRecord {
    let token: string;
    let expiresIn: number | undefined;
    if (typeof result === "string") {
      token = result;
    } else if (result !== null && typeof result === "object" && typeof result.token === "string") {
      token = result.token;
      expiresIn = result.expiresIn;
      if (expiresIn !== undefined) {
        if (
          typeof expiresIn !== "number" ||
          !Number.isFinite(expiresIn) ||
          expiresIn <= 0 ||
          expiresIn > 600 ||
          !Number.isSafeInteger(expiresIn * 1000)
        ) {
          throw new TokenShapeError(
            "token expiresIn must be a positive number of seconds up to 600",
          );
        }
      }
    } else {
      throw new TokenShapeError("token provider returned an invalid result");
    }
    if (token.length === 0) {
      throw new TokenShapeError("token provider returned an empty token");
    }
    if (this.isRejected(token)) {
      throw new StaleTokenError();
    }
    const claims = decodeUntrustedJwtClaims(token);
    if (this.expectedSub !== undefined && claims.sub !== this.expectedSub) {
      throw new TokenShapeError("token sub does not match expectedSub");
    }
    if (this.expectedApp !== undefined && claims.app !== this.expectedApp) {
      throw new TokenShapeError("token app does not match expectedApp");
    }
    if (this.expectedIssuer !== undefined && claims.iss !== this.expectedIssuer) {
      throw new TokenShapeError("token iss does not match expectedIssuer");
    }
    const claimsLifetimeMs = (claims.exp - claims.iat) * 1000;
    const lifetimeMs =
      expiresIn !== undefined ? Math.min(expiresIn * 1000, claimsLifetimeMs) : claimsLifetimeMs;
    if (!(lifetimeMs > 0)) {
      throw new TokenShapeError("token lifetime must be positive");
    }
    const expiresAtMonoMs = startedMonoMs + lifetimeMs - this.skewSafetyMs;
    const baseLead = Math.min(this.refreshLeadMs, lifetimeMs / 2);
    let jitterFactor = 1;
    if (this.jitterRatio > 0) {
      let r = this.clock.random();
      if (!(r >= 0 && r < 1)) {
        r = 0;
      }
      jitterFactor = 1 + (r * 2 - 1) * this.jitterRatio;
      if (jitterFactor < 0) {
        jitterFactor = 0;
      }
    }
    const refreshAtMonoMs = expiresAtMonoMs - baseLead * jitterFactor;
    return {
      token,
      claims,
      lifetimeMs,
      expiresAtMonoMs,
      refreshAtMonoMs,
    };
  }

  private clearFlightTimer(flight: RefreshFlight): void {
    if (flight.timerArmed) {
      this.clock.clearTimer(flight.timerHandle);
      flight.timerHandle = null;
      flight.timerArmed = false;
    }
  }

  private createFlight(reason: string): RefreshFlight {
    const cancel = createCancelSource();
    let resolveFn: (record: TokenRecord) => void = () => undefined;
    let rejectFn: (error: unknown) => void = () => undefined;
    const promise = new Promise<TokenRecord>((resolve, reject) => {
      resolveFn = resolve;
      rejectFn = reject;
    });
    // Capture monotonic start before calling the provider.
    const startedMonoMs = this.clock.monotonicMs();
    return {
      promise,
      resolve: resolveFn,
      reject: rejectFn,
      cancel,
      startedMonoMs,
      reason,
      rejectionEpochAtStart: this.rejectionEpoch,
      invalidationGenAtStart: this.invalidationGen,
      settled: false,
      timerArmed: false,
      timerHandle: null,
    };
  }

  private launchProvider(flight: RefreshFlight): void {
    if (flight.settled || this.disposedFlag) {
      return;
    }
    let resultOrPromise: TokenProviderResult | Promise<TokenProviderResult>;
    try {
      resultOrPromise = this.provider({
        signal: flight.cancel.signal,
        reason: flight.reason,
      });
    } catch (error) {
      this.finishFlightFailure(flight, error);
      return;
    }
    if (flight.settled) {
      return;
    }
    if (this.providerTimeoutMs > 0) {
      flight.timerArmed = true;
      flight.timerHandle = this.clock.setTimer(() => {
        flight.timerArmed = false;
        flight.timerHandle = null;
        if (flight.settled) {
          return;
        }
        const timeoutError = new Error("token provider timed out");
        flight.cancel.cancel(timeoutError);
        this.finishFlightFailure(flight, timeoutError);
      }, this.providerTimeoutMs);
    }
    Promise.resolve(resultOrPromise).then(
      (result) => {
        if (flight.settled) {
          return;
        }
        let record: TokenRecord;
        try {
          record = this.decodeProviderResult(flight.startedMonoMs, result);
        } catch (error) {
          this.finishFlightFailure(flight, error);
          return;
        }
        this.finishFlightSuccess(flight, record);
      },
      (error: unknown) => {
        this.finishFlightFailure(flight, error);
      },
    );
  }

  private startRefresh(reason: string): RefreshFlight {
    if (this.inFlight !== null) {
      return this.inFlight;
    }
    const flight = this.createFlight(reason);
    this.inFlight = flight;
    this.launchProvider(flight);
    return flight;
  }

  private finishFlightSuccess(flight: RefreshFlight, record: TokenRecord): void {
    if (flight.settled) {
      return;
    }
    flight.settled = true;
    this.clearFlightTimer(flight);
    if (this.disposedFlag) {
      return;
    }
    if (this.inFlight === flight) {
      this.inFlight = null;
    }
    this.currentToken = record.token;
    this.currentRecord = record;
    this.backgroundAttempt = 0;
    this.nextRetryMonoMs = 0;
    this.lastRefreshError = null;
    if (flight.reason === "rejected") {
      this.lastRejectedRefreshEpoch = flight.rejectionEpochAtStart;
    }
    this.scheduleRefreshTimer(record);
    flight.resolve(record);
  }

  private finishFlightFailure(flight: RefreshFlight, error: unknown): void {
    if (flight.settled) {
      return;
    }
    flight.settled = true;
    this.clearFlightTimer(flight);
    if (this.inFlight === flight) {
      this.inFlight = null;
    }
    const normalized =
      error instanceof Error || (error !== null && typeof error === "object")
        ? error
        : new TokenUnavailableError(error);
    if (!this.disposedFlag) {
      if (this.onRefreshError !== undefined) {
        try {
          this.onRefreshError(normalized);
        } catch {
          // Observer failures must not alter token state.
        }
      }
      if (isDegradable(normalized)) {
        const retryDelay = this.nextRetryDelay();
        this.backgroundAttempt += 1;
        this.nextRetryMonoMs = this.clock.monotonicMs() + retryDelay;
        this.lastRefreshError = normalized;
        if (this.currentRecord !== null) {
          this.scheduleRetryTimer(retryDelay);
        }
      }
    }
    flight.reject(normalized);
  }

  private validCached(now: number): TokenRecord | null {
    const record = this.currentRecord;
    const token = this.currentToken;
    if (record === null || token === null) {
      return null;
    }
    if (this.isRejected(token)) {
      return null;
    }
    if (now >= record.expiresAtMonoMs) {
      return null;
    }
    return record;
  }

  private wrapFailure(error: unknown): unknown {
    if (
      error instanceof TokenShapeError ||
      error instanceof StaleTokenError ||
      error instanceof DisposedError ||
      error instanceof TokenUnavailableError
    ) {
      return error;
    }
    if (!isDegradable(error)) {
      return error;
    }
    return new TokenUnavailableError(error);
  }

  private awaitFlightPromise(
    promise: Promise<TokenRecord>,
    signal: CancelSignal | undefined,
  ): Promise<TokenRecord> {
    if (signal === undefined) {
      return promise;
    }
    if (signal.cancelled) {
      return Promise.reject(new TransportError("cancelled"));
    }
    return new Promise<TokenRecord>((resolve, reject) => {
      let settled = false;
      let unsubscribe: (() => void) | null = null;
      const cleanup = (): void => {
        if (unsubscribe !== null) {
          const fn = unsubscribe;
          unsubscribe = null;
          fn();
        }
      };
      unsubscribe = signal.onCancel(() => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        reject(new TransportError("cancelled"));
      });
      promise.then(
        (value) => {
          if (settled) {
            return;
          }
          settled = true;
          cleanup();
          resolve(value);
        },
        (error: unknown) => {
          if (settled) {
            return;
          }
          settled = true;
          cleanup();
          reject(error);
        },
      );
    });
  }

  private async awaitStaleFlight(
    promise: Promise<TokenRecord>,
    signal: CancelSignal | undefined,
  ): Promise<void> {
    try {
      await this.awaitFlightPromise(promise, signal);
    } catch (error) {
      if (error instanceof TransportError && error.kind === "cancelled") {
        throw error;
      }
      if (signal !== undefined && signal.cancelled) {
        throw new TransportError("cancelled");
      }
      if (this.disposedFlag) {
        throw new DisposedError("TokenManager has been disposed");
      }
    }
    if (this.disposedFlag) {
      throw new DisposedError("TokenManager has been disposed");
    }
    if (signal !== undefined && signal.cancelled) {
      throw new TransportError("cancelled");
    }
  }

  private async executeForceRefresh(
    reason: string,
    cached: TokenRecord | null,
    minValidityMs: number,
    signal: CancelSignal | undefined,
  ): Promise<string> {
    let startReason = reason;
    let flight: RefreshFlight | null = null;
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const existing = this.inFlight;
      if (existing === null) {
        flight = this.startRefresh(startReason);
        break;
      }
      if (existing.invalidationGenAtStart < this.invalidationGen) {
        startReason = "rejected";
        await this.awaitStaleFlight(existing.promise, signal);
        continue;
      }
      flight = existing;
      break;
    }
    if (flight === null) {
      flight = this.startRefresh(startReason);
    }
    try {
      return await this.awaitFlightWithFallback(flight, cached, minValidityMs, signal);
    } catch (error) {
      if (
        !this.disposedFlag &&
        isStaleFailure(error) &&
        flight.reason !== "rejected" &&
        (signal === undefined || !signal.cancelled)
      ) {
        const retryFlight = this.startRefresh("rejected");
        return this.awaitFlightWithFallback(retryFlight, cached, minValidityMs, signal);
      }
      throw error;
    }
  }

  async getToken(options?: GetTokenOptions): Promise<string> {
    if (this.disposedFlag) {
      throw new DisposedError("TokenManager has been disposed");
    }
    const opts: GetTokenOptions = options === undefined ? {} : options;
    const signal = opts.signal;
    if (signal !== undefined && signal.cancelled) {
      throw new TransportError("cancelled");
    }
    const forceRefresh = opts.forceRefresh === true;
    const minValidityMs =
      opts.minValidityMs === undefined ? this.defaultMinValidityMs : opts.minValidityMs;
    const reason =
      opts.reason === undefined ? (forceRefresh ? "forced" : "request") : opts.reason;
    const now = this.clock.monotonicMs();
    const cached = this.validCached(now);

    if (
      forceRefresh &&
      reason === "rejected" &&
      cached !== null &&
      this.lastRejectedRefreshEpoch === this.rejectionEpoch
    ) {
      return cached.token;
    }

    if (forceRefresh) {
      return this.executeForceRefresh(reason, cached, minValidityMs, signal);
    }

    if (now < this.nextRetryMonoMs) {
      if (cached !== null && now < cached.expiresAtMonoMs - 5000) {
        return cached.token;
      }
      throw new TokenUnavailableError(this.lastRefreshError);
    }

    if (cached === null) {
      if (
        this.inFlight !== null &&
        this.inFlight.invalidationGenAtStart < this.invalidationGen
      ) {
        return this.executeForceRefresh("rejected", null, minValidityMs, signal);
      }
      const flight = this.startRefresh(opts.reason === undefined ? "initial" : opts.reason);
      return this.awaitFlightWithFallback(flight, null, minValidityMs, signal);
    }

    if (now < cached.refreshAtMonoMs) {
      return cached.token;
    }

    const expiryFloor = cached.expiresAtMonoMs - minValidityMs;
    if (now < expiryFloor) {
      if (this.inFlight === null) {
        this.backgroundRefresh("proactive");
      }
      return cached.token;
    }

    const flight = this.startRefresh(opts.reason === undefined ? "expiring" : opts.reason);
    return this.awaitFlightWithFallback(flight, cached, minValidityMs, signal);
  }

  private async awaitFlightWithFallback(
    flight: RefreshFlight,
    cached: TokenRecord | null,
    minValidityMs: number,
    signal: CancelSignal | undefined,
  ): Promise<string> {
    void minValidityMs;
    try {
      const record = await this.awaitFlightPromise(flight.promise, signal);
      return record.token;
    } catch (error) {
      if (error instanceof TransportError && error.kind === "cancelled") {
        throw error;
      }
      if (signal !== undefined && signal.cancelled) {
        throw new TransportError("cancelled");
      }
      if (this.disposedFlag) {
        throw error;
      }
      const now = this.clock.monotonicMs();
      const currentCached = this.validCached(now);
      const fallback = cached !== null ? cached : currentCached;
      const fallbackValid =
        fallback !== null &&
        !this.isRejected(fallback.token) &&
        now < fallback.expiresAtMonoMs - 5000;
      if (isDegradable(error) && fallback !== null && fallbackValid) {
        return fallback.token;
      }
      throw this.wrapFailure(error);
    }
  }

  dispose(): void {
    if (this.disposedFlag) {
      return;
    }
    this.disposedFlag = true;
    this.clearTimer();
    const flight = this.inFlight;
    if (flight !== null) {
      flight.settled = true;
      this.clearFlightTimer(flight);
      this.inFlight = null;
      flight.cancel.cancel(new DisposedError("TokenManager has been disposed"));
      flight.reject(new DisposedError("TokenManager has been disposed"));
    }
    this.currentToken = null;
    this.currentRecord = null;
  }
}
