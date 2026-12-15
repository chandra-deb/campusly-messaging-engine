"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.TokenManager = void 0;
exports.isTokenManager = isTokenManager;
const clock_js_1 = require("./clock.js");
const errors_js_1 = require("./errors.js");
const jwt_js_1 = require("./jwt.js");
const TOKEN_MANAGER_BRAND = Symbol.for("campusly.messaging.tokenManager");
function isStaleFailure(error) {
    return error instanceof errors_js_1.StaleTokenError || isStaleError(error);
}
function isTokenManagerBranded(value) {
    if (value === null || typeof value !== "object") {
        return false;
    }
    const record = value;
    return record[TOKEN_MANAGER_BRAND] === true;
}
function isTokenManager(value) {
    if (!isTokenManagerBranded(value)) {
        return false;
    }
    const candidate = value;
    return (typeof candidate.getToken === "function" &&
        typeof candidate.invalidate === "function" &&
        typeof candidate.isRejected === "function");
}
function isDegradable(error) {
    if (error instanceof errors_js_1.TokenShapeError || error instanceof errors_js_1.StaleTokenError || error instanceof errors_js_1.DisposedError) {
        return false;
    }
    if (isStaleError(error) || isTokenShapeFailure(error) || isDisposedFailure(error)) {
        return false;
    }
    return true;
}
// Cross-module guards avoid instanceof dependence on a single module copy.
function symbolFlag(value, key) {
    if (value === null || typeof value !== "object") {
        return false;
    }
    const record = value;
    return record[Symbol.for(key)] !== undefined;
}
function isStaleError(value) {
    return symbolFlag(value, "campusly.messaging.error.kind") && errorKind(value) === "StaleTokenError";
}
function isTokenShapeFailure(value) {
    return symbolFlag(value, "campusly.messaging.error.kind") && errorKind(value) === "TokenShapeError";
}
function isDisposedFailure(value) {
    return symbolFlag(value, "campusly.messaging.error.kind") && errorKind(value) === "DisposedError";
}
function errorKind(value) {
    if (value === null || typeof value !== "object") {
        return "";
    }
    const record = value;
    const kind = record[Symbol.for("campusly.messaging.error.kind")];
    return typeof kind === "string" ? kind : "";
}
class TokenManager {
    constructor(options) {
        if (options === null || typeof options !== "object" || typeof options.provider !== "function") {
            throw new errors_js_1.TokenShapeError("TokenManager requires a token provider function");
        }
        this.provider = options.provider;
        this.clock = options.clock === undefined ? clock_js_1.defaultClock : options.clock;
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
    get disposed() {
        return this.disposedFlag;
    }
    isRejected(token) {
        for (let i = 0; i < this.rejectedRing.length; i += 1) {
            if (this.rejectedRing[i] === token) {
                return true;
            }
        }
        return false;
    }
    rememberRejected(token) {
        if (this.isRejected(token)) {
            return;
        }
        this.rejectedRing.push(token);
        if (this.rejectedRing.length > 8) {
            this.rejectedRing.shift();
        }
    }
    invalidate(token) {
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
    clearTimer() {
        if (this.timerArmed) {
            this.clock.clearTimer(this.timerHandle);
            this.timerHandle = null;
            this.timerArmed = false;
        }
    }
    armTimer(delayMs, callback) {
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
    scheduleRefreshTimer(record) {
        const now = this.clock.monotonicMs();
        const delay = record.refreshAtMonoMs - now;
        this.armTimer(delay, () => {
            this.backgroundRefresh("proactive");
        });
    }
    nextRetryDelay() {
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
    scheduleRetryTimer(delay) {
        if (this.disposedFlag) {
            return;
        }
        this.armTimer(delay, () => {
            this.backgroundRefresh("proactive");
        });
    }
    backgroundRefresh(reason) {
        if (this.disposedFlag || this.inFlight !== null) {
            return;
        }
        const flight = this.startRefresh(reason);
        flight.promise.then(() => undefined, () => undefined);
    }
    decodeProviderResult(startedMonoMs, result) {
        let token;
        let expiresIn;
        if (typeof result === "string") {
            token = result;
        }
        else if (result !== null && typeof result === "object" && typeof result.token === "string") {
            token = result.token;
            expiresIn = result.expiresIn;
            if (expiresIn !== undefined) {
                if (typeof expiresIn !== "number" ||
                    !Number.isFinite(expiresIn) ||
                    expiresIn <= 0 ||
                    expiresIn > 600 ||
                    !Number.isSafeInteger(expiresIn * 1000)) {
                    throw new errors_js_1.TokenShapeError("token expiresIn must be a positive number of seconds up to 600");
                }
            }
        }
        else {
            throw new errors_js_1.TokenShapeError("token provider returned an invalid result");
        }
        if (token.length === 0) {
            throw new errors_js_1.TokenShapeError("token provider returned an empty token");
        }
        if (this.isRejected(token)) {
            throw new errors_js_1.StaleTokenError();
        }
        const claims = (0, jwt_js_1.decodeUntrustedJwtClaims)(token);
        if (this.expectedSub !== undefined && claims.sub !== this.expectedSub) {
            throw new errors_js_1.TokenShapeError("token sub does not match expectedSub");
        }
        if (this.expectedApp !== undefined && claims.app !== this.expectedApp) {
            throw new errors_js_1.TokenShapeError("token app does not match expectedApp");
        }
        if (this.expectedIssuer !== undefined && claims.iss !== this.expectedIssuer) {
            throw new errors_js_1.TokenShapeError("token iss does not match expectedIssuer");
        }
        const claimsLifetimeMs = (claims.exp - claims.iat) * 1000;
        const lifetimeMs = expiresIn !== undefined ? Math.min(expiresIn * 1000, claimsLifetimeMs) : claimsLifetimeMs;
        if (!(lifetimeMs > 0)) {
            throw new errors_js_1.TokenShapeError("token lifetime must be positive");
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
    clearFlightTimer(flight) {
        if (flight.timerArmed) {
            this.clock.clearTimer(flight.timerHandle);
            flight.timerHandle = null;
            flight.timerArmed = false;
        }
    }
    createFlight(reason) {
        const cancel = (0, clock_js_1.createCancelSource)();
        let resolveFn = () => undefined;
        let rejectFn = () => undefined;
        const promise = new Promise((resolve, reject) => {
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
    launchProvider(flight) {
        if (flight.settled || this.disposedFlag) {
            return;
        }
        let resultOrPromise;
        try {
            resultOrPromise = this.provider({
                signal: flight.cancel.signal,
                reason: flight.reason,
            });
        }
        catch (error) {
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
        Promise.resolve(resultOrPromise).then((result) => {
            if (flight.settled) {
                return;
            }
            let record;
            try {
                record = this.decodeProviderResult(flight.startedMonoMs, result);
            }
            catch (error) {
                this.finishFlightFailure(flight, error);
                return;
            }
            this.finishFlightSuccess(flight, record);
        }, (error) => {
            this.finishFlightFailure(flight, error);
        });
    }
    startRefresh(reason) {
        if (this.inFlight !== null) {
            return this.inFlight;
        }
        const flight = this.createFlight(reason);
        this.inFlight = flight;
        this.launchProvider(flight);
        return flight;
    }
    finishFlightSuccess(flight, record) {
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
    finishFlightFailure(flight, error) {
        if (flight.settled) {
            return;
        }
        flight.settled = true;
        this.clearFlightTimer(flight);
        if (this.inFlight === flight) {
            this.inFlight = null;
        }
        const normalized = error instanceof Error || (error !== null && typeof error === "object")
            ? error
            : new errors_js_1.TokenUnavailableError(error);
        if (!this.disposedFlag) {
            if (this.onRefreshError !== undefined) {
                try {
                    this.onRefreshError(normalized);
                }
                catch {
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
    validCached(now) {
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
    wrapFailure(error) {
        if (error instanceof errors_js_1.TokenShapeError ||
            error instanceof errors_js_1.StaleTokenError ||
            error instanceof errors_js_1.DisposedError ||
            error instanceof errors_js_1.TokenUnavailableError) {
            return error;
        }
        if (!isDegradable(error)) {
            return error;
        }
        return new errors_js_1.TokenUnavailableError(error);
    }
    awaitFlightPromise(promise, signal) {
        if (signal === undefined) {
            return promise;
        }
        if (signal.cancelled) {
            return Promise.reject(new errors_js_1.TransportError("cancelled"));
        }
        return new Promise((resolve, reject) => {
            let settled = false;
            let unsubscribe = null;
            const cleanup = () => {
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
                reject(new errors_js_1.TransportError("cancelled"));
            });
            promise.then((value) => {
                if (settled) {
                    return;
                }
                settled = true;
                cleanup();
                resolve(value);
            }, (error) => {
                if (settled) {
                    return;
                }
                settled = true;
                cleanup();
                reject(error);
            });
        });
    }
    async awaitStaleFlight(promise, signal) {
        try {
            await this.awaitFlightPromise(promise, signal);
        }
        catch (error) {
            if (error instanceof errors_js_1.TransportError && error.kind === "cancelled") {
                throw error;
            }
            if (signal !== undefined && signal.cancelled) {
                throw new errors_js_1.TransportError("cancelled");
            }
            if (this.disposedFlag) {
                throw new errors_js_1.DisposedError("TokenManager has been disposed");
            }
        }
        if (this.disposedFlag) {
            throw new errors_js_1.DisposedError("TokenManager has been disposed");
        }
        if (signal !== undefined && signal.cancelled) {
            throw new errors_js_1.TransportError("cancelled");
        }
    }
    async executeForceRefresh(reason, cached, minValidityMs, signal) {
        let startReason = reason;
        let flight = null;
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
        }
        catch (error) {
            if (!this.disposedFlag &&
                isStaleFailure(error) &&
                flight.reason !== "rejected" &&
                (signal === undefined || !signal.cancelled)) {
                const retryFlight = this.startRefresh("rejected");
                return this.awaitFlightWithFallback(retryFlight, cached, minValidityMs, signal);
            }
            throw error;
        }
    }
    async getToken(options) {
        if (this.disposedFlag) {
            throw new errors_js_1.DisposedError("TokenManager has been disposed");
        }
        const opts = options === undefined ? {} : options;
        const signal = opts.signal;
        if (signal !== undefined && signal.cancelled) {
            throw new errors_js_1.TransportError("cancelled");
        }
        const forceRefresh = opts.forceRefresh === true;
        const minValidityMs = opts.minValidityMs === undefined ? this.defaultMinValidityMs : opts.minValidityMs;
        const reason = opts.reason === undefined ? (forceRefresh ? "forced" : "request") : opts.reason;
        const now = this.clock.monotonicMs();
        const cached = this.validCached(now);
        if (forceRefresh &&
            reason === "rejected" &&
            cached !== null &&
            this.lastRejectedRefreshEpoch === this.rejectionEpoch) {
            return cached.token;
        }
        if (forceRefresh) {
            return this.executeForceRefresh(reason, cached, minValidityMs, signal);
        }
        if (now < this.nextRetryMonoMs) {
            if (cached !== null && now < cached.expiresAtMonoMs - 5000) {
                return cached.token;
            }
            throw new errors_js_1.TokenUnavailableError(this.lastRefreshError);
        }
        if (cached === null) {
            if (this.inFlight !== null &&
                this.inFlight.invalidationGenAtStart < this.invalidationGen) {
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
    async awaitFlightWithFallback(flight, cached, minValidityMs, signal) {
        void minValidityMs;
        try {
            const record = await this.awaitFlightPromise(flight.promise, signal);
            return record.token;
        }
        catch (error) {
            if (error instanceof errors_js_1.TransportError && error.kind === "cancelled") {
                throw error;
            }
            if (signal !== undefined && signal.cancelled) {
                throw new errors_js_1.TransportError("cancelled");
            }
            if (this.disposedFlag) {
                throw error;
            }
            const now = this.clock.monotonicMs();
            const currentCached = this.validCached(now);
            const fallback = cached !== null ? cached : currentCached;
            const fallbackValid = fallback !== null &&
                !this.isRejected(fallback.token) &&
                now < fallback.expiresAtMonoMs - 5000;
            if (isDegradable(error) && fallback !== null && fallbackValid) {
                return fallback.token;
            }
            throw this.wrapFailure(error);
        }
    }
    dispose() {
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
            flight.cancel.cancel(new errors_js_1.DisposedError("TokenManager has been disposed"));
            flight.reject(new errors_js_1.DisposedError("TokenManager has been disposed"));
        }
        this.currentToken = null;
        this.currentRecord = null;
    }
}
exports.TokenManager = TokenManager;
