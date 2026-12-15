"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.ReadSeqSyncer = void 0;
const clock_js_1 = require("./clock.js");
const errors_js_1 = require("./errors.js");
function isTerminalError(error) {
    if ((0, errors_js_1.isMessagingError)(error)) {
        if (error.status === 404 && error.code === "unavailable") {
            return true;
        }
        if (error.status === 403) {
            return true;
        }
    }
    return false;
}
class ReadSeqSyncer {
    constructor(options) {
        if (options === null || typeof options !== "object") {
            throw new errors_js_1.ValidationError("ReadSeqSyncer requires options");
        }
        if (options.client === null || typeof options.client !== "object") {
            throw new errors_js_1.ValidationError("ReadSeqSyncer requires a MessagingClient");
        }
        if (typeof options.conversationId !== "string" || options.conversationId.length === 0) {
            throw new errors_js_1.ValidationError("ReadSeqSyncer requires conversationId");
        }
        this.client = options.client;
        this.conversationId = options.conversationId;
        this.clock = options.clock === undefined ? clock_js_1.defaultClock : options.clock;
        this.debounceMs = options.debounceMs === undefined ? 500 : options.debounceMs;
        this.maxWaitMs = options.maxWaitMs === undefined ? 2000 : options.maxWaitMs;
        this.retryBaseMs = options.retryBaseMs === undefined ? 1000 : options.retryBaseMs;
        this.retryMaxMs = options.retryMaxMs === undefined ? 30000 : options.retryMaxMs;
        this.stopTimeoutMs = options.stopTimeoutMs === undefined ? 2000 : options.stopTimeoutMs;
        this.onAck = options.onAck;
        this.onReadState = options.onReadState;
        this.onError = options.onError;
        this.desired = 0;
        this.acked = 0;
        this.inFlight = null;
        this.timerArmed = false;
        this.timerHandle = null;
        this.retryArmed = false;
        this.retryHandle = null;
        this.retryAttempt = 0;
        this.pendingSinceMono = null;
        this.lastMarkMono = 0;
        this.lastAttemptSucceeded = true;
        this.lastFailureKind = "none";
        this.lastAttemptError = null;
        this.lastResponseState = null;
        this.terminalFlag = false;
        this.terminalErrorValue = null;
        this.stoppedFlag = false;
        this.stoppingFlag = false;
        this.stopPromise = null;
        let resolveStop = () => undefined;
        this.stopFinishedPromise = new Promise((resolve) => {
            resolveStop = resolve;
        });
        this.resolveStopFinished = resolveStop;
    }
    get desiredSeq() {
        return this.desired;
    }
    get ackedSeq() {
        return this.acked;
    }
    get terminal() {
        return this.terminalFlag;
    }
    get terminalError() {
        return this.terminalErrorValue;
    }
    get stopped() {
        return this.stoppedFlag;
    }
    emitError(error, terminal) {
        if (terminal && error !== null && typeof error === "object") {
            try {
                error.terminal = true;
            }
            catch {
                // ignore frozen errors
            }
        }
        if (this.onError !== undefined) {
            try {
                this.onError(error, { terminal });
            }
            catch {
                // ignore observer errors
            }
        }
    }
    emitAck(state) {
        if (this.onAck !== undefined) {
            try {
                this.onAck(state);
            }
            catch {
                // ignore observer errors
            }
        }
        if (this.onReadState !== undefined) {
            try {
                this.onReadState(state);
            }
            catch {
                // ignore observer errors
            }
        }
    }
    clearDebounceTimer() {
        if (this.timerArmed) {
            this.clock.clearTimer(this.timerHandle);
            this.timerHandle = null;
            this.timerArmed = false;
        }
    }
    clearRetryTimer() {
        if (this.retryArmed) {
            this.clock.clearTimer(this.retryHandle);
            this.retryHandle = null;
            this.retryArmed = false;
        }
    }
    nextRetryDelay() {
        const exponent = this.retryAttempt > 20 ? 20 : this.retryAttempt;
        const scaled = this.retryBaseMs * Math.pow(2, exponent);
        let cap = scaled < this.retryMaxMs ? scaled : this.retryMaxMs;
        if (cap < this.retryBaseMs) {
            cap = this.retryBaseMs;
        }
        let r = this.clock.random();
        if (!(r >= 0 && r < 1)) {
            r = 0;
        }
        return cap / 2 + r * (cap / 2);
    }
    scheduleRetry() {
        if (this.terminalFlag || this.stoppedFlag || this.stoppingFlag || this.retryArmed) {
            return;
        }
        const delay = this.nextRetryDelay();
        this.retryAttempt += 1;
        this.retryArmed = true;
        this.retryHandle = this.clock.setTimer(() => {
            this.retryArmed = false;
            this.retryHandle = null;
            if (this.terminalFlag || this.stoppedFlag || this.stoppingFlag) {
                return;
            }
            if (this.desired <= this.acked) {
                return;
            }
            this.sendOnce().then(() => undefined, () => undefined);
        }, delay > 0 ? delay : 0);
    }
    scheduleDebounce() {
        if (this.terminalFlag ||
            this.stoppedFlag ||
            this.stoppingFlag ||
            this.inFlight !== null ||
            this.retryArmed ||
            this.desired <= this.acked) {
            return;
        }
        const now = this.clock.monotonicMs();
        if (this.pendingSinceMono === null) {
            this.pendingSinceMono = now;
        }
        const maxWaitRemaining = this.pendingSinceMono + this.maxWaitMs - now;
        let delay = this.debounceMs;
        if (maxWaitRemaining < delay) {
            delay = maxWaitRemaining;
        }
        if (delay < 0) {
            delay = 0;
        }
        this.clearDebounceTimer();
        this.timerArmed = true;
        this.timerHandle = this.clock.setTimer(() => {
            this.timerArmed = false;
            this.timerHandle = null;
            if (this.terminalFlag || this.stoppedFlag || this.stoppingFlag || this.inFlight !== null) {
                return;
            }
            if (this.desired <= this.acked) {
                return;
            }
            this.sendOnce().then(() => undefined, () => undefined);
        }, delay);
    }
    markRead(seq) {
        if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 0) {
            throw new errors_js_1.ValidationError("seq must be a non-negative safe integer");
        }
        if (this.stoppedFlag || this.stoppingFlag || this.terminalFlag) {
            return;
        }
        if (seq > this.desired) {
            this.desired = seq;
        }
        this.lastMarkMono = this.clock.monotonicMs();
        if (this.desired <= this.acked) {
            this.pendingSinceMono = null;
            this.clearDebounceTimer();
            return;
        }
        if (this.pendingSinceMono === null) {
            this.pendingSinceMono = this.lastMarkMono;
        }
        if (this.inFlight !== null) {
            return;
        }
        if (this.retryArmed) {
            return;
        }
        this.scheduleDebounce();
    }
    noteServerReadSeq(seq) {
        if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 0) {
            return;
        }
        if (seq > this.acked) {
            this.acked = seq;
        }
        if (seq > this.desired) {
            this.desired = seq;
        }
        if (this.desired <= this.acked) {
            this.pendingSinceMono = null;
            this.clearDebounceTimer();
        }
    }
    async performSend(target) {
        try {
            const response = await this.client.markRead(this.conversationId, target);
            return { ok: true, response };
        }
        catch (error) {
            return { ok: false, error };
        }
    }
    handleFailure(error) {
        this.lastAttemptSucceeded = false;
        this.lastResponseState = null;
        this.lastFailureKind = "other";
        this.lastAttemptError = error;
        if (this.stoppedFlag) {
            return;
        }
        if ((0, errors_js_1.isMessagingError)(error)) {
            if (error.status === 400 && error.code === "invalid_request") {
                this.lastFailureKind = "invalid_request";
                this.desired = this.acked;
                this.pendingSinceMono = null;
                this.clearDebounceTimer();
                this.clearRetryTimer();
                this.emitError(error, false);
                return;
            }
            if (isTerminalError(error)) {
                this.lastFailureKind = "terminal";
                this.terminalFlag = true;
                this.terminalErrorValue = error;
                this.clearDebounceTimer();
                this.clearRetryTimer();
                this.pendingSinceMono = null;
                this.emitError(error, true);
                return;
            }
            if (error.status === 429 || error.status >= 500) {
                this.lastFailureKind = "retryable";
                this.emitError(error, false);
                if (!this.stoppingFlag) {
                    this.scheduleRetry();
                }
                return;
            }
            this.lastFailureKind = "other";
            this.desired = this.acked;
            this.pendingSinceMono = null;
            this.clearDebounceTimer();
            this.emitError(error, false);
            return;
        }
        // Transport/network/timeout/cancelled failures are retryable here.
        this.lastFailureKind = "retryable";
        this.emitError(error, false);
        if (!this.stoppingFlag) {
            this.scheduleRetry();
        }
    }
    sendOnce(allowStopping = false) {
        if (this.inFlight !== null) {
            return this.inFlight.promise;
        }
        if (this.stoppedFlag || this.terminalFlag || this.desired <= this.acked) {
            return Promise.resolve();
        }
        if (this.stoppingFlag && !allowStopping) {
            return Promise.resolve();
        }
        this.clearDebounceTimer();
        this.clearRetryTimer();
        this.pendingSinceMono = null;
        const target = this.desired;
        let resolveFlight = () => undefined;
        const promise = new Promise((resolve) => {
            resolveFlight = resolve;
        });
        this.inFlight = { seq: target, promise };
        const outcomePromise = this.performSend(target);
        outcomePromise.then((outcome) => {
            this.inFlight = null;
            if (this.stoppedFlag) {
                resolveFlight();
                return;
            }
            if (outcome.ok && outcome.response !== undefined) {
                const response = outcome.response;
                this.lastAttemptSucceeded = true;
                this.lastFailureKind = "none";
                this.lastAttemptError = null;
                this.lastResponseState = response;
                this.retryAttempt = 0;
                this.clearRetryTimer();
                let nextAcked = this.acked;
                if (response.read_seq > nextAcked) {
                    nextAcked = response.read_seq;
                }
                if (target > nextAcked) {
                    nextAcked = target;
                }
                this.acked = nextAcked;
                if (this.desired < this.acked) {
                    this.desired = this.acked;
                }
                this.emitAck(response);
                if (this.desired > this.acked && !this.stoppingFlag) {
                    this.scheduleDebounce();
                }
            }
            else {
                this.handleFailure(outcome.error);
            }
            resolveFlight();
        }, (unexpected) => {
            this.inFlight = null;
            this.handleFailure(unexpected);
            resolveFlight();
        });
        return promise;
    }
    throwIfTerminal() {
        if (this.terminalFlag) {
            if (this.terminalErrorValue !== null && this.terminalErrorValue !== undefined) {
                throw this.terminalErrorValue;
            }
        }
    }
    async flush() {
        if (this.stoppedFlag) {
            if (this.desired > this.acked) {
                throw new errors_js_1.DisposedError("ReadSeqSyncer stopped");
            }
            return null;
        }
        if (this.terminalFlag) {
            this.throwIfTerminal();
            return null;
        }
        this.clearDebounceTimer();
        if (this.desired <= this.acked) {
            return null;
        }
        this.clearRetryTimer();
        while (!this.stoppedFlag && !this.terminalFlag) {
            if (this.inFlight !== null) {
                const flightPromise = this.inFlight.promise;
                await Promise.race([flightPromise, this.stopFinishedPromise]);
                if (this.stoppedFlag) {
                    if (this.desired > this.acked) {
                        throw new errors_js_1.DisposedError("ReadSeqSyncer stopped");
                    }
                    return null;
                }
                if (this.stoppingFlag) {
                    if (this.desired > this.acked) {
                        throw new errors_js_1.DisposedError("ReadSeqSyncer stopped");
                    }
                    return null;
                }
                if (this.terminalFlag) {
                    this.throwIfTerminal();
                    return null;
                }
                if (this.lastFailureKind === "invalid_request" && this.lastAttemptError != null) {
                    throw this.lastAttemptError;
                }
                if (this.retryArmed || !this.lastAttemptSucceeded) {
                    return null;
                }
                if (this.desired <= this.acked) {
                    return this.lastResponseState;
                }
                continue;
            }
            if (this.stoppingFlag) {
                if (this.desired > this.acked) {
                    throw new errors_js_1.DisposedError("ReadSeqSyncer stopped");
                }
                return null;
            }
            if (this.desired <= this.acked) {
                return null;
            }
            this.lastAttemptSucceeded = true;
            await this.sendOnce();
            if (this.stoppedFlag && this.desired > this.acked) {
                throw new errors_js_1.DisposedError("ReadSeqSyncer stopped");
            }
            if (this.terminalFlag) {
                this.throwIfTerminal();
                return null;
            }
            if (this.stoppedFlag) {
                return null;
            }
            if (this.lastFailureKind === "invalid_request" && this.lastAttemptError != null) {
                throw this.lastAttemptError;
            }
            if (this.retryArmed || !this.lastAttemptSucceeded) {
                return null;
            }
            if (this.desired <= this.acked) {
                return this.lastResponseState;
            }
        }
        if (this.terminalFlag) {
            this.throwIfTerminal();
            return null;
        }
        if (this.stoppedFlag && this.desired > this.acked) {
            throw new errors_js_1.DisposedError("ReadSeqSyncer stopped");
        }
        return null;
    }
    stop() {
        if (this.stopPromise !== null) {
            return this.stopPromise;
        }
        if (this.stoppedFlag) {
            return Promise.resolve();
        }
        this.stoppingFlag = true;
        this.clearDebounceTimer();
        this.clearRetryTimer();
        this.pendingSinceMono = null;
        this.stopPromise = new Promise((resolve) => {
            let settled = false;
            let timerArmed = false;
            let timerHandle = null;
            let stopFlushUsed = false;
            const finish = () => {
                if (settled) {
                    return;
                }
                settled = true;
                if (timerArmed) {
                    this.clock.clearTimer(timerHandle);
                    timerArmed = false;
                }
                this.stoppingFlag = false;
                this.stoppedFlag = true;
                this.resolveStopFinished();
                resolve();
            };
            const waitExisting = (promise) => {
                promise.then(() => {
                    if (settled) {
                        return;
                    }
                    if (this.lastAttemptSucceeded &&
                        !this.terminalFlag &&
                        !this.stoppedFlag &&
                        this.desired > this.acked &&
                        !stopFlushUsed) {
                        sendStopFlush();
                    }
                    else {
                        finish();
                    }
                }, () => {
                    finish();
                });
            };
            const sendStopFlush = () => {
                if (settled) {
                    return;
                }
                if (this.terminalFlag || this.stoppedFlag || this.desired <= this.acked) {
                    finish();
                    return;
                }
                if (this.inFlight !== null) {
                    waitExisting(this.inFlight.promise);
                    return;
                }
                if (stopFlushUsed) {
                    finish();
                    return;
                }
                stopFlushUsed = true;
                this.sendOnce(true).then(() => {
                    if (settled) {
                        return;
                    }
                    finish();
                }, () => {
                    finish();
                });
            };
            if (this.stopTimeoutMs > 0) {
                timerArmed = true;
                timerHandle = this.clock.setTimer(() => {
                    timerArmed = false;
                    finish();
                }, this.stopTimeoutMs);
            }
            if (this.terminalFlag) {
                const flight = this.inFlight;
                if (flight === null) {
                    finish();
                }
                else {
                    waitExisting(flight.promise);
                }
                return;
            }
            if (this.desired > this.acked) {
                sendStopFlush();
            }
            else {
                const flight = this.inFlight;
                if (flight === null) {
                    finish();
                }
                else {
                    waitExisting(flight.promise);
                }
            }
        });
        return this.stopPromise;
    }
    dispose() {
        return this.stop();
    }
}
exports.ReadSeqSyncer = ReadSeqSyncer;
