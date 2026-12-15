"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.RoomSyncer = void 0;
exports.classifyWsClose = classifyWsClose;
const clock_js_1 = require("./clock.js");
const transports_js_1 = require("./transports.js");
const encoding_js_1 = require("./encoding.js");
const errors_js_1 = require("./errors.js");
const token_manager_js_1 = require("./token_manager.js");
const timestamp_js_1 = require("./timestamp.js");
const UUID_LOWER_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const APP_PATTERN = /^[A-Za-z0-9._-]{1,128}$/;
function classifyWsClose(code, opened) {
    if (code === 4401) {
        return "token_refresh";
    }
    if (code === 4403 || code === 4408 || code === 1002) {
        return "terminal";
    }
    if (code === 1006 && !opened) {
        return "opaque_probe";
    }
    return "retryable";
}
function meetsHealLowerBound(candidate, anchor, windowMicros) {
    if ((0, timestamp_js_1.compareTimestamps)(candidate, anchor) >= 0) {
        return true;
    }
    const deltaSeconds = anchor.epochSeconds - candidate.epochSeconds;
    const maxSeconds = Math.floor(windowMicros / 1000000) + 1;
    if (deltaSeconds > maxSeconds) {
        return false;
    }
    const deltaUs = deltaSeconds * 1000000 - candidate.micros + anchor.micros;
    return deltaUs <= windowMicros;
}
function isRecord(value) {
    return value !== null && typeof value === "object" && !Array.isArray(value);
}
function exactKeys(record, keys) {
    const present = Object.keys(record);
    if (present.length !== keys.length) {
        return false;
    }
    for (let i = 0; i < keys.length; i += 1) {
        const key = keys[i];
        if (key === undefined) {
            return false;
        }
        if (!Object.prototype.hasOwnProperty.call(record, key)) {
            return false;
        }
    }
    return true;
}
function isTombstone(message) {
    return message.redacted_at !== undefined;
}
function messageSeq(message) {
    if (!isRecord(message)) {
        throw new errors_js_1.ProtocolError("invalid_frame", "message must be an object");
    }
    const seq = message.seq;
    if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 1) {
        throw new errors_js_1.ProtocolError("invalid_frame", "message seq must be a positive safe integer");
    }
    return seq;
}
function localMessageSeq(message) {
    if (!isRecord(message)) {
        throw new errors_js_1.ValidationError("message must be an object");
    }
    const seq = message.seq;
    if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 1) {
        throw new errors_js_1.ValidationError("message seq must be a positive safe integer");
    }
    return seq;
}
function parseMessageTimestamp(message) {
    if (typeof message.created_at !== "string") {
        return null;
    }
    return (0, timestamp_js_1.parseRfc3339Micros)(message.created_at);
}
function markTerminalOnError(error) {
    if (error !== null && typeof error === "object") {
        try {
            error.terminal = true;
        }
        catch {
            // Frozen error objects are still reported via the callback metadata.
        }
    }
}
function isTerminalHttpFailure(error) {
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
function isCursorAheadError(error) {
    if (error instanceof errors_js_1.CursorAheadError) {
        return true;
    }
    return (error !== null &&
        typeof error === "object" &&
        error[Symbol.for("campusly.messaging.error.kind")] ===
            "CursorAheadError");
}
function isSyncGapFailure(error) {
    if (error instanceof errors_js_1.SyncGapError) {
        return true;
    }
    return (error !== null &&
        typeof error === "object" &&
        error[Symbol.for("campusly.messaging.error.kind")] ===
            "SyncGapError");
}
class RoomSyncer {
    constructor(options) {
        if (options === null || typeof options !== "object") {
            throw new errors_js_1.ValidationError("RoomSyncer requires options");
        }
        if (options.client === null || typeof options.client !== "object") {
            throw new errors_js_1.ValidationError("RoomSyncer requires a MessagingClient");
        }
        if (options.ws === null || typeof options.ws !== "object" || typeof options.ws.connect !== "function") {
            throw new errors_js_1.ValidationError("RoomSyncer requires a WebSocketTransport");
        }
        if (typeof options.wsUrl !== "string" || options.wsUrl.length === 0) {
            throw new errors_js_1.ValidationError("RoomSyncer requires wsUrl");
        }
        if (typeof options.conversationId !== "string" || options.conversationId.length === 0) {
            throw new errors_js_1.ValidationError("RoomSyncer requires conversationId");
        }
        this.client = options.client;
        this.ws = options.ws;
        this.wsUrl = options.wsUrl;
        this.conversationId = options.conversationId;
        const candidateTokens = options.tokens !== undefined ? options.tokens : options.tokenProvider !== undefined ? options.tokenProvider : options.client.tokens;
        this.tokenSource = candidateTokens;
        this.clock = options.clock === undefined ? clock_js_1.defaultClock : options.clock;
        this.cursorStore = options.cursorStore === undefined ? null : options.cursorStore;
        const scope = options.cursorScope !== undefined ? options.cursorScope : options.scope !== undefined ? options.scope : "";
        this.cursorKey =
            this.cursorStore === null ? null : (0, transports_js_1.cursorStorageKey)(scope, options.conversationId);
        this.explicitCursor = options.cursor !== undefined;
        this.hasSeedMessages =
            options.seedMessages !== undefined && options.seedMessages.length > 0;
        const initialCursor = options.cursor === undefined ? 0 : options.cursor;
        if (typeof initialCursor !== "number" ||
            !Number.isSafeInteger(initialCursor) ||
            initialCursor < 0) {
            throw new errors_js_1.ValidationError("cursor must be a non-negative safe integer");
        }
        this.cursorValue = initialCursor;
        this.pageLimit =
            options.pageLimit === undefined ? 50 : options.pageLimit;
        if (!Number.isSafeInteger(this.pageLimit) || this.pageLimit < 1 || this.pageLimit > 100) {
            throw new errors_js_1.ValidationError("pageLimit must be an integer between 1 and 100");
        }
        this.healWindowMicros =
            options.healWindowMicros === undefined ? 35000000 : options.healWindowMicros;
        this.emptyRetryDelayMs =
            options.emptyRetryDelayMs === undefined ? 50 : options.emptyRetryDelayMs;
        this.maxEmptyRetries =
            options.maxEmptyRetries === undefined ? 3 : options.maxEmptyRetries;
        this.backoffBaseMs =
            options.backoffBaseMs === undefined ? 100 : options.backoffBaseMs;
        this.backoffMaxMs =
            options.backoffMaxMs === undefined ? 2000 : options.backoffMaxMs;
        this.onMessage = options.onMessage;
        this.onRedaction = options.onRedaction;
        this.onError = options.onError;
        this.onDegraded = options.onDegraded;
        this.onReady = options.onReady;
        this.cursorLoadedFlag = false;
        this.startPromise = null;
        this.coldHealCursor = initialCursor;
        this.coldHealPending = false;
        this.startedFlag = false;
        this.stoppedFlag = false;
        this.epoch = 0;
        this.terminal = null;
        this.stopReason = null;
        this.delivering = false;
        this.lifetimeCancel = (0, clock_js_1.createCancelSource)();
        this.pumpRunning = false;
        this.pumpPromise = null;
        this.idleWaiters = [];
        this.retryBlocked = false;
        this.retryTimerArmed = false;
        this.retryTimerHandle = null;
        this.reconnectTimerArmed = false;
        this.reconnectTimerHandle = null;
        this.reconnectAttempt = 0;
        this.callbackRetryAttempt = 0;
        this.forwardEmptyRetries = 0;
        this.redactionAttempts = new Map();
        this.cache = new Map();
        this.redactedApplied = new Set();
        this.newestCreatedAt = null;
        this.healAnchor = null;
        this.healDue = false;
        this.coldHealActive = false;
        this.coldHealAnchor = null;
        this.coldHealBefore = initialCursor + 1;
        this.postColdHealStart = null;
        this.forwardDue = false;
        this.redactionSeqs = new Set();
        this.senderAcks = new Map();
        this.seenEventIds = new Set();
        this.seenEventOrder = [];
        this.maxHintSeq = initialCursor;
        this.activeSocketGen = 0;
        this.socketGenerationCounter = 0;
        this.currentSocket = null;
        this.pendingAuthFrame = null;
        this.openedFlag = false;
        this.readyFlag = false;
        this.usedToken = null;
        this.expiredToken = null;
        this.consecutiveAuthTokens = [];
        this.authRetryReason = "";
        this.authRetryOpened = false;
        this.opaqueFailureCount = 0;
        this.degradedEmitted = false;
        this.connecting = false;
        this.opaqueProbePending = false;
        this.pendingReconnectAfterOpaque = false;
        this.seqWaiters = [];
        this.redactionWaiters = [];
        if (options.seedMessages !== undefined) {
            for (let i = 0; i < options.seedMessages.length; i += 1) {
                const seeded = options.seedMessages[i];
                if (seeded === undefined) {
                    continue;
                }
                const seq = localMessageSeq(seeded);
                this.cache.set(seq, seeded);
                if (isTombstone(seeded)) {
                    this.redactedApplied.add(seq);
                }
                const ts = parseMessageTimestamp(seeded);
                if (ts !== null) {
                    this.noteNewestTimestamp(ts);
                }
            }
        }
    }
    get cursor() {
        return this.cursorValue;
    }
    get messages() {
        const entries = [];
        this.cache.forEach((value) => {
            entries.push(value);
        });
        entries.sort((left, right) => left.seq - right.seq);
        return entries;
    }
    get terminalError() {
        return this.terminal;
    }
    isActive(epoch) {
        return !this.stoppedFlag && this.terminal === null && this.epoch === epoch;
    }
    assertNotDelivering() {
        if (this.delivering) {
            throw new errors_js_1.ReentrancyError();
        }
    }
    emitError(error, terminal) {
        if (this.stoppedFlag) {
            return;
        }
        if (terminal) {
            markTerminalOnError(error);
        }
        if (this.onError === undefined) {
            return;
        }
        try {
            this.onError(error, { terminal });
        }
        catch {
            // Observer errors must not break sync state.
        }
    }
    emitDegraded() {
        if (this.stoppedFlag || this.onDegraded === undefined) {
            return;
        }
        try {
            this.onDegraded({ reason: "ws_handshake" });
        }
        catch {
            // ignore observer error
        }
    }
    clearRetryTimer() {
        if (this.retryTimerArmed) {
            this.clock.clearTimer(this.retryTimerHandle);
            this.retryTimerHandle = null;
            this.retryTimerArmed = false;
        }
        this.retryBlocked = false;
    }
    clearReconnectTimer() {
        if (this.reconnectTimerArmed) {
            this.clock.clearTimer(this.reconnectTimerHandle);
            this.reconnectTimerHandle = null;
            this.reconnectTimerArmed = false;
        }
    }
    clearWaiterTimers() {
        for (let i = 0; i < this.seqWaiters.length; i += 1) {
            const waiter = this.seqWaiters[i];
            if (waiter !== undefined && waiter.timerArmed) {
                this.clock.clearTimer(waiter.timerHandle);
                waiter.timerArmed = false;
            }
        }
        for (let i = 0; i < this.redactionWaiters.length; i += 1) {
            const waiter = this.redactionWaiters[i];
            if (waiter !== undefined && waiter.timerArmed) {
                this.clock.clearTimer(waiter.timerHandle);
                waiter.timerArmed = false;
            }
        }
    }
    failTerminal(error) {
        if (this.stoppedFlag || this.terminal !== null) {
            return;
        }
        this.terminal = error;
        markTerminalOnError(error);
        this.coldHealActive = false;
        this.postColdHealStart = null;
        this.epoch += 1;
        this.clearRetryTimer();
        this.clearReconnectTimer();
        this.pendingReconnectAfterOpaque = false;
        this.opaqueProbePending = false;
        this.lifetimeCancel.cancel(error);
        this.dropCurrentSocket();
        this.rejectWaiters(error);
        this.emitError(error, true);
        this.resolveIdleWaiters();
    }
    cleanupSeqWaiter(waiter) {
        if (waiter.timerArmed) {
            this.clock.clearTimer(waiter.timerHandle);
            waiter.timerArmed = false;
            waiter.timerHandle = null;
        }
        if (waiter.unsubscribe !== null) {
            const unsubscribe = waiter.unsubscribe;
            waiter.unsubscribe = null;
            unsubscribe();
        }
    }
    cleanupRedactionWaiter(waiter) {
        if (waiter.timerArmed) {
            this.clock.clearTimer(waiter.timerHandle);
            waiter.timerArmed = false;
            waiter.timerHandle = null;
        }
        if (waiter.unsubscribe !== null) {
            const unsubscribe = waiter.unsubscribe;
            waiter.unsubscribe = null;
            unsubscribe();
        }
    }
    rejectWaiters(error) {
        const seqWaiters = this.seqWaiters.slice();
        this.seqWaiters.length = 0;
        for (let i = 0; i < seqWaiters.length; i += 1) {
            const waiter = seqWaiters[i];
            if (waiter !== undefined) {
                this.cleanupSeqWaiter(waiter);
                waiter.reject(error);
            }
        }
        const redactionWaiters = this.redactionWaiters.slice();
        this.redactionWaiters.length = 0;
        for (let i = 0; i < redactionWaiters.length; i += 1) {
            const waiter = redactionWaiters[i];
            if (waiter !== undefined) {
                this.cleanupRedactionWaiter(waiter);
                waiter.reject(error);
            }
        }
    }
    dropCurrentSocket() {
        const socket = this.currentSocket;
        this.activeSocketGen = 0;
        this.currentSocket = null;
        this.pendingAuthFrame = null;
        this.openedFlag = false;
        this.readyFlag = false;
        if (socket !== null) {
            try {
                socket.close();
            }
            catch {
                // ignore transport close errors
            }
        }
    }
    resolveIdleWaiters() {
        if (this.pumpRunning) {
            return;
        }
        if (this.hasPumpWork()) {
            return;
        }
        const waiters = this.idleWaiters.slice();
        this.idleWaiters.length = 0;
        for (let i = 0; i < waiters.length; i += 1) {
            const resolve = waiters[i];
            if (resolve !== undefined) {
                resolve();
            }
        }
    }
    stop() {
        if (this.stoppedFlag) {
            return;
        }
        this.stoppedFlag = true;
        this.epoch += 1;
        this.clearRetryTimer();
        this.clearReconnectTimer();
        this.pendingReconnectAfterOpaque = false;
        this.opaqueProbePending = false;
        this.stopReason = new errors_js_1.DisposedError("RoomSyncer stopped");
        this.lifetimeCancel.cancel(this.stopReason);
        this.dropCurrentSocket();
        this.rejectWaiters(this.stopReason);
        this.resolveIdleWaiters();
    }
    start() {
        this.assertNotDelivering();
        if (this.stoppedFlag) {
            throw new errors_js_1.DisposedError("RoomSyncer is stopped");
        }
        if (this.startedFlag) {
            return this.startPromise === null ? Promise.resolve() : this.startPromise;
        }
        this.startedFlag = true;
        const promise = this.startInternal();
        this.startPromise = promise;
        return promise;
    }
    async startInternal() {
        const epoch = this.epoch;
        if (!this.explicitCursor && this.cursorStore !== null && this.cursorKey !== null) {
            try {
                const loaded = await this.cursorStore.load(this.cursorKey);
                if (!this.isActive(epoch)) {
                    return;
                }
                if (loaded !== null) {
                    if (typeof loaded !== "number" || !Number.isSafeInteger(loaded) || loaded < 0) {
                        const error = new errors_js_1.ValidationError("stored cursor is corrupt");
                        this.emitError(error, false);
                        this.cursorValue = 0;
                    }
                    else {
                        this.cursorValue = loaded;
                        if (loaded > this.maxHintSeq) {
                            this.maxHintSeq = loaded;
                        }
                    }
                }
            }
            catch (error) {
                if (!this.isActive(epoch)) {
                    return;
                }
                this.emitError(error, false);
                this.cursorValue = 0;
            }
        }
        if (!this.isActive(epoch)) {
            return;
        }
        this.coldHealCursor = this.cursorValue;
        this.coldHealPending =
            this.cursorValue > 0 && !this.hasSeedMessages && this.onRedaction !== undefined;
        this.cursorLoadedFlag = true;
        const staleAcks = [];
        this.senderAcks.forEach((_message, seq) => {
            if (seq <= this.cursorValue) {
                staleAcks.push(seq);
            }
        });
        for (let i = 0; i < staleAcks.length; i += 1) {
            const staleSeq = staleAcks[i];
            if (staleSeq !== undefined) {
                this.senderAcks.delete(staleSeq);
            }
        }
        if (this.hasPumpWork()) {
            this.schedulePump();
        }
        await this.connectAttempt("initial");
    }
    async fetchConnectToken(authRetry) {
        const source = this.tokenSource;
        if ((0, token_manager_js_1.isTokenManager)(source)) {
            try {
                return await source.getToken({
                    minValidityMs: 30000,
                    reason: authRetry ? "expired" : "ws",
                    signal: this.lifetimeCancel.signal,
                });
            }
            catch (error) {
                if (authRetry && ((0, errors_js_1.isStaleTokenError)(error) || errorNameIs(error, "StaleTokenError"))) {
                    throw new errors_js_1.StaleTokenError();
                }
                throw error;
            }
        }
        const provider = source;
        const token = await provider();
        if (typeof token !== "string" || token.length === 0) {
            throw new errors_js_1.ValidationError("token provider returned an invalid token");
        }
        if (authRetry && this.expiredToken !== null && token === this.expiredToken) {
            throw new errors_js_1.StaleTokenError();
        }
        return token;
    }
    async connectAttempt(reason) {
        if (this.stoppedFlag || this.terminal !== null || this.connecting) {
            return;
        }
        this.connecting = true;
        const authRetry = reason === "auth_retry";
        try {
            let token;
            try {
                token = await this.fetchConnectToken(authRetry);
            }
            catch (error) {
                if (this.stoppedFlag || this.terminal !== null) {
                    return;
                }
                if (authRetry && ((0, errors_js_1.isStaleTokenError)(error) || errorNameIs(error, "StaleTokenError"))) {
                    this.failTerminal(new errors_js_1.WebSocketClosedError(4401, this.authRetryReason, {
                        opened: this.authRetryOpened,
                        staleToken: true,
                    }));
                    return;
                }
                if ((0, errors_js_1.isDisposedError)(error) || errorNameIs(error, "DisposedError")) {
                    return;
                }
                this.emitError(error, false);
                this.scheduleReconnectBackoff(false);
                return;
            }
            if (this.stoppedFlag || this.terminal !== null) {
                return;
            }
            this.socketGenerationCounter += 1;
            const gen = this.socketGenerationCounter;
            this.activeSocketGen = gen;
            const epoch = this.epoch;
            this.openedFlag = false;
            this.readyFlag = false;
            this.usedToken = token;
            this.pendingAuthFrame = null;
            const handlers = {
                onOpen: () => {
                    this.handleOpen(gen);
                },
                onText: (data) => {
                    this.handleText(gen, data);
                },
                onNonText: () => {
                    this.handleNonText(gen);
                },
                onClose: (event) => {
                    this.handleClose(gen, event.code, event.reason, event.opened);
                },
            };
            let handle;
            try {
                handle = this.ws.connect(this.wsUrl, handlers);
            }
            catch (error) {
                this.activeSocketGen = 0;
                if (!this.stoppedFlag && this.terminal === null) {
                    this.emitError(error, false);
                    this.scheduleReconnectBackoff(false);
                }
                return;
            }
            if (!this.isActive(epoch) || this.activeSocketGen !== gen) {
                try {
                    handle.close();
                }
                catch {
                    // ignore
                }
                return;
            }
            this.currentSocket = handle;
            if (this.openedFlag && this.pendingAuthFrame !== null) {
                const frame = this.pendingAuthFrame;
                this.pendingAuthFrame = null;
                try {
                    handle.send(frame);
                }
                catch (error) {
                    this.handleProtocolViolation(error);
                }
            }
        }
        finally {
            this.connecting = false;
        }
    }
    handleOpen(gen) {
        if (gen !== this.activeSocketGen || this.stoppedFlag || this.terminal !== null) {
            return;
        }
        this.openedFlag = true;
        this.opaqueFailureCount = 0;
        this.degradedEmitted = false;
        const frame = JSON.stringify({
            type: "auth",
            credential: this.usedToken === null ? "" : this.usedToken,
            conversation_id: this.conversationId,
        });
        if (this.currentSocket === null) {
            this.pendingAuthFrame = frame;
            return;
        }
        try {
            this.currentSocket.send(frame);
        }
        catch (error) {
            this.handleProtocolViolation(error);
        }
    }
    handleNonText(gen) {
        if (gen !== this.activeSocketGen || this.stoppedFlag || this.terminal !== null) {
            return;
        }
        this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "binary WebSocket frames are not supported"));
    }
    handleProtocolViolation(error) {
        if (this.stoppedFlag || this.terminal !== null) {
            return;
        }
        this.emitError(error, false);
        this.noteHealAnchorAtLoss();
        this.consecutiveAuthTokens = [];
        this.dropCurrentSocket();
        this.scheduleReconnectBackoff(false);
    }
    handleText(gen, data) {
        if (gen !== this.activeSocketGen || this.stoppedFlag || this.terminal !== null) {
            return;
        }
        let parsed;
        try {
            parsed = (0, encoding_js_1.parseJsonWithCode)(data, "invalid_frame");
        }
        catch (error) {
            this.handleProtocolViolation(error);
            return;
        }
        if (!isRecord(parsed)) {
            this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "frame must be a JSON object"));
            return;
        }
        const frameType = parsed.type;
        if (typeof frameType !== "string") {
            this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "frame type must be a string"));
            return;
        }
        if (!this.readyFlag) {
            if (frameType !== "ready") {
                this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "server sent a non-ready frame before ready"));
                return;
            }
            if (!exactKeys(parsed, ["type"])) {
                this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "ready frame must have exactly one key"));
                return;
            }
            this.handleReady();
            return;
        }
        if (frameType === "hint") {
            if (!exactKeys(parsed, ["type", "hint"])) {
                this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "hint frame has unexpected keys"));
                return;
            }
            let hint;
            try {
                hint = this.validateHint(parsed.hint);
            }
            catch (error) {
                this.handleProtocolViolation(error);
                return;
            }
            this.handleHint(hint);
            return;
        }
        if (frameType === "ready") {
            this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "duplicate ready frame after admission"));
            return;
        }
        this.handleProtocolViolation(new errors_js_1.ProtocolError("invalid_frame", "unexpected server frame type"));
    }
    validateHint(value) {
        if (!isRecord(value)) {
            throw new errors_js_1.ProtocolError("invalid_frame", "hint must be a JSON object");
        }
        if (!exactKeys(value, [
            "schema_version",
            "event_id",
            "event_type",
            "app",
            "conversation_id",
            "seq",
            "created_at",
        ])) {
            throw new errors_js_1.ProtocolError("invalid_frame", "hint must have exactly seven fields");
        }
        if (value.schema_version !== 1) {
            throw new errors_js_1.ProtocolError("invalid_frame", "unsupported hint schema_version");
        }
        if (typeof value.event_id !== "string" || !UUID_LOWER_PATTERN.test(value.event_id)) {
            throw new errors_js_1.ProtocolError("invalid_frame", "malformed hint event_id");
        }
        if (value.event_type !== "message.created.v1" && value.event_type !== "message.redacted.v1") {
            throw new errors_js_1.ProtocolError("invalid_frame", "unsupported hint event_type");
        }
        if (typeof value.app !== "string" || !APP_PATTERN.test(value.app)) {
            throw new errors_js_1.ProtocolError("invalid_frame", "malformed hint app");
        }
        if (typeof value.conversation_id !== "string" || !UUID_LOWER_PATTERN.test(value.conversation_id)) {
            throw new errors_js_1.ProtocolError("invalid_frame", "malformed hint conversation_id");
        }
        if (value.conversation_id !== this.conversationId.toLowerCase()) {
            throw new errors_js_1.ProtocolError("invalid_frame", "hint conversation_id mismatch");
        }
        if (typeof value.seq !== "number" || !Number.isSafeInteger(value.seq) || value.seq < 1) {
            throw new errors_js_1.ProtocolError("invalid_frame", "malformed hint seq");
        }
        if (typeof value.created_at !== "string") {
            throw new errors_js_1.ProtocolError("invalid_frame", "malformed hint created_at");
        }
        const ts = (0, timestamp_js_1.parseRfc3339Micros)(value.created_at);
        if (ts === null) {
            throw new errors_js_1.ProtocolError("invalid_timestamp", "invalid hint created_at");
        }
        return value;
    }
    handleReady() {
        this.readyFlag = true;
        this.consecutiveAuthTokens = [];
        this.reconnectAttempt = 0;
        this.opaqueFailureCount = 0;
        this.degradedEmitted = false;
        if (this.cursorValue > 0 && this.onRedaction !== undefined) {
            this.healDue = true;
            if (this.newestCreatedAt !== null) {
                this.noteHealAnchorAtLoss();
            }
        }
        this.forwardDue = true;
        if (this.cursorValue > 0 || this.socketGenerationCounter > 1) {
            this.senderAcks.clear();
        }
        if (this.onReady !== undefined && !this.stoppedFlag) {
            try {
                this.onReady();
            }
            catch {
                // ignore observer error
            }
        }
        this.schedulePump();
    }
    handleHint(hint) {
        if (this.seenEventIds.has(hint.event_id)) {
            return;
        }
        this.rememberEventId(hint.event_id);
        if (hint.seq > this.maxHintSeq) {
            this.maxHintSeq = hint.seq;
        }
        if (hint.event_type === "message.redacted.v1") {
            this.redactionSeqs.add(hint.seq);
        }
        this.schedulePump();
    }
    rememberEventId(eventId) {
        if (this.seenEventOrder.length >= 256) {
            const oldest = this.seenEventOrder.shift();
            if (oldest !== undefined) {
                this.seenEventIds.delete(oldest);
            }
        }
        this.seenEventOrder.push(eventId);
        this.seenEventIds.add(eventId);
    }
    noteNewestTimestamp(ts) {
        if (this.newestCreatedAt === null || (0, timestamp_js_1.compareTimestamps)(ts, this.newestCreatedAt) > 0) {
            this.newestCreatedAt = ts;
        }
    }
    noteHealAnchorAtLoss() {
        if (this.onRedaction === undefined || this.cursorValue <= 0) {
            return;
        }
        const anchor = this.newestCreatedAt;
        if (anchor === null) {
            return;
        }
        if (this.healAnchor === null || (0, timestamp_js_1.compareTimestamps)(anchor, this.healAnchor) < 0) {
            this.healAnchor = anchor;
        }
    }
    handleClose(gen, code, reason, opened) {
        if (gen !== this.activeSocketGen || this.stoppedFlag || this.terminal !== null) {
            return;
        }
        this.activeSocketGen = 0;
        this.currentSocket = null;
        this.pendingAuthFrame = null;
        this.openedFlag = false;
        this.readyFlag = false;
        this.noteHealAnchorAtLoss();
        const classification = classifyWsClose(code, opened);
        if (opened) {
            this.opaqueFailureCount = 0;
            this.degradedEmitted = false;
        }
        if (classification === "terminal") {
            this.failTerminal(new errors_js_1.WebSocketClosedError(code, reason, { opened }));
            return;
        }
        if (classification === "token_refresh") {
            const token = this.usedToken;
            if (token !== null) {
                if (!this.consecutiveAuthTokens.includes(token)) {
                    this.consecutiveAuthTokens.push(token);
                }
                if (this.consecutiveAuthTokens.length >= 3) {
                    this.failTerminal(new errors_js_1.AuthRejectedError(this.consecutiveAuthTokens.length));
                    return;
                }
            }
            this.expiredToken = token;
            this.authRetryReason = reason;
            this.authRetryOpened = opened;
            if (token !== null && (0, token_manager_js_1.isTokenManager)(this.tokenSource)) {
                this.tokenSource.invalidate(token);
            }
            Promise.resolve().then(() => {
                if (this.stoppedFlag || this.terminal !== null) {
                    return;
                }
                this.connectAttempt("auth_retry").then(() => undefined, () => undefined);
            });
            return;
        }
        this.consecutiveAuthTokens = [];
        if (classification === "opaque_probe") {
            this.opaqueFailureCount += 1;
            if (this.opaqueFailureCount === 6 && !this.degradedEmitted) {
                this.degradedEmitted = true;
                this.emitDegraded();
            }
            this.pendingReconnectAfterOpaque = true;
            this.opaqueProbePending = true;
            this.schedulePump();
            return;
        }
        this.scheduleReconnectBackoff(false);
    }
    scheduleReconnectBackoff(forceCap) {
        if (this.stoppedFlag || this.terminal !== null) {
            return;
        }
        this.clearReconnectTimer();
        let cap;
        if (forceCap) {
            cap = this.backoffMaxMs;
        }
        else {
            const exponent = this.reconnectAttempt > 20 ? 20 : this.reconnectAttempt;
            const scaled = this.backoffBaseMs * Math.pow(2, exponent);
            cap = scaled < this.backoffMaxMs ? scaled : this.backoffMaxMs;
        }
        if (cap < this.backoffBaseMs) {
            cap = this.backoffBaseMs;
        }
        this.reconnectAttempt += 1;
        let r = this.clock.random();
        if (!(r >= 0 && r < 1)) {
            r = 0;
        }
        const delay = cap / 2 + r * (cap / 2);
        this.reconnectTimerArmed = true;
        const epoch = this.epoch;
        this.reconnectTimerHandle = this.clock.setTimer(() => {
            this.reconnectTimerArmed = false;
            this.reconnectTimerHandle = null;
            if (!this.isActive(epoch)) {
                return;
            }
            this.connectAttempt("reconnect").then(() => undefined, () => undefined);
        }, delay > 0 ? delay : 0);
    }
    schedulePumpRetry(delayMs) {
        if (this.stoppedFlag || this.terminal !== null) {
            return;
        }
        if (this.retryTimerArmed) {
            return;
        }
        this.retryBlocked = true;
        this.retryTimerArmed = true;
        const epoch = this.epoch;
        this.retryTimerHandle = this.clock.setTimer(() => {
            this.retryTimerArmed = false;
            this.retryTimerHandle = null;
            if (!this.isActive(epoch)) {
                return;
            }
            this.retryBlocked = false;
            this.schedulePump();
        }, delayMs > 0 ? delayMs : 0);
    }
    nextBackoffDelay(attempt) {
        const exponent = attempt > 20 ? 20 : attempt;
        const scaled = this.backoffBaseMs * Math.pow(2, exponent);
        let cap = scaled < this.backoffMaxMs ? scaled : this.backoffMaxMs;
        if (cap < this.backoffBaseMs) {
            cap = this.backoffBaseMs;
        }
        let r = this.clock.random();
        if (!(r >= 0 && r < 1)) {
            r = 0;
        }
        return cap / 2 + r * (cap / 2);
    }
    scheduleCallbackRetry() {
        const delay = this.nextBackoffDelay(this.callbackRetryAttempt);
        this.callbackRetryAttempt += 1;
        this.schedulePumpRetry(delay);
    }
    scheduleEmptyRetry() {
        const delay = this.emptyRetryDelayMs;
        this.schedulePumpRetry(delay);
    }
    hasPumpWork() {
        if (this.stoppedFlag || this.terminal !== null || this.retryBlocked) {
            return false;
        }
        if (this.opaqueProbePending) {
            return true;
        }
        if (this.healDue && this.onRedaction !== undefined) {
            return true;
        }
        if (this.shouldForwardWork()) {
            return true;
        }
        if (this.hasReadyRedaction()) {
            return true;
        }
        return false;
    }
    shouldForwardWork() {
        if (this.stoppedFlag || this.terminal !== null) {
            return false;
        }
        if (this.senderAcks.has(this.cursorValue + 1)) {
            return true;
        }
        if (this.forwardDue) {
            return true;
        }
        return this.maxHintSeq > this.cursorValue;
    }
    hasReadyRedaction() {
        let found = false;
        this.redactionSeqs.forEach((seq) => {
            if (seq <= this.cursorValue) {
                if (this.isRedactedSeq(seq)) {
                    this.redactionSeqs.delete(seq);
                    this.redactionAttempts.delete(seq);
                }
                else {
                    found = true;
                }
            }
        });
        return found;
    }
    pickReadyRedaction() {
        let best = null;
        const seqs = [];
        this.redactionSeqs.forEach((seq) => {
            if (seq <= this.cursorValue && !this.isRedactedSeq(seq)) {
                seqs.push(seq);
            }
        });
        seqs.sort((left, right) => left - right);
        const first = seqs[0];
        if (first !== undefined) {
            best = first;
        }
        return best;
    }
    isRedactedSeq(seq) {
        if (this.redactedApplied.has(seq)) {
            return true;
        }
        const cached = this.cache.get(seq);
        if (cached !== undefined && isTombstone(cached)) {
            return true;
        }
        return false;
    }
    schedulePump() {
        if (this.stoppedFlag || this.terminal !== null) {
            return;
        }
        if (this.pumpRunning) {
            return;
        }
        this.pumpRunning = true;
        const promise = this.runPumpLoop();
        this.pumpPromise = promise;
        promise.then(() => {
            if (this.pumpPromise === promise) {
                this.pumpPromise = null;
            }
            this.pumpRunning = false;
            this.afterPumpIdle();
        }, () => {
            if (this.pumpPromise === promise) {
                this.pumpPromise = null;
            }
            this.pumpRunning = false;
            this.afterPumpIdle();
        });
    }
    afterPumpIdle() {
        if (this.stoppedFlag) {
            this.resolveIdleWaiters();
            return;
        }
        if (this.terminal !== null) {
            this.resolveIdleWaiters();
            return;
        }
        if (this.hasPumpWork()) {
            this.schedulePump();
            return;
        }
        if (this.pendingReconnectAfterOpaque) {
            this.pendingReconnectAfterOpaque = false;
            this.scheduleReconnectBackoff(this.opaqueFailureCount >= 6);
        }
        this.resolveIdleWaiters();
    }
    async runPumpLoop() {
        while (!this.stoppedFlag && this.terminal === null && this.hasPumpWork()) {
            const epoch = this.epoch;
            try {
                if (this.opaqueProbePending) {
                    this.opaqueProbePending = false;
                    await this.runOpaqueProbe(epoch);
                }
                else if (this.healDue && this.onRedaction !== undefined) {
                    await this.runHeal(epoch);
                }
                else if (this.shouldForwardWork()) {
                    await this.runForward(epoch);
                }
                else if (this.hasReadyRedaction()) {
                    const seq = this.pickReadyRedaction();
                    if (seq !== null) {
                        await this.runRedaction(seq, epoch);
                    }
                }
                else {
                    break;
                }
            }
            catch (error) {
                if (!this.stoppedFlag && this.terminal === null) {
                    this.emitError(error, false);
                    this.forwardDue = true;
                    this.scheduleCallbackRetry();
                }
                break;
            }
            if (!this.isActive(epoch)) {
                break;
            }
        }
    }
    async whenIdle() {
        this.assertNotDelivering();
        if (!this.pumpRunning && !this.hasPumpWork()) {
            return;
        }
        await new Promise((resolve) => {
            this.idleWaiters.push(resolve);
        });
    }
    catchUp() {
        this.assertNotDelivering();
        if (!this.startedFlag) {
            throw new errors_js_1.ValidationError("RoomSyncer must be started before catchUp()");
        }
        if (this.stoppedFlag || this.terminal !== null) {
            return;
        }
        this.forwardDue = true;
        if (!this.cursorLoadedFlag) {
            return;
        }
        this.schedulePump();
    }
    syncPending() {
        this.catchUp();
    }
    async invokeCallback(callback, message, epoch) {
        if (callback === undefined) {
            return this.isActive(epoch);
        }
        if (!this.isActive(epoch)) {
            return false;
        }
        let result;
        this.delivering = true;
        try {
            result = callback(message);
        }
        catch (error) {
            this.delivering = false;
            throw error;
        }
        this.delivering = false;
        if (result !== undefined && result !== null) {
            const maybeThenable = result;
            if (typeof maybeThenable.then === "function") {
                await result;
            }
        }
        return this.isActive(epoch);
    }
    async saveCursorIfNeeded() {
        if (this.cursorStore === null || this.cursorKey === null) {
            return;
        }
        try {
            await this.cursorStore.save(this.cursorKey, this.cursorValue);
        }
        catch (error) {
            if (!this.stoppedFlag && this.terminal === null) {
                this.emitError(error, false);
            }
        }
    }
    async commitMessage(message, epoch, fromSenderAck) {
        if (!this.isActive(epoch)) {
            return "aborted";
        }
        const seq = message.seq;
        if (this.cursorValue >= seq) {
            this.senderAcks.delete(seq);
            return "ok";
        }
        if (seq !== this.cursorValue + 1) {
            return "aborted";
        }
        try {
            const proceed = await this.invokeCallback(this.onMessage, message, epoch);
            if (!proceed) {
                return "aborted";
            }
        }
        catch (error) {
            if (!this.stoppedFlag && this.terminal === null) {
                this.emitError(error, false);
                if (!fromSenderAck) {
                    this.forwardDue = true;
                }
                this.scheduleCallbackRetry();
            }
            return "retry";
        }
        if (!this.isActive(epoch)) {
            return "aborted";
        }
        this.cache.set(seq, message);
        if (isTombstone(message)) {
            this.redactedApplied.add(seq);
            this.redactionSeqs.delete(seq);
            this.redactionAttempts.delete(seq);
        }
        this.cursorValue = seq;
        this.senderAcks.delete(seq);
        this.forwardEmptyRetries = 0;
        this.callbackRetryAttempt = 0;
        const ts = parseMessageTimestamp(message);
        if (ts !== null) {
            this.noteNewestTimestamp(ts);
        }
        this.notifySeqWaiters();
        if (isTombstone(message)) {
            this.notifyRedactionWaiters();
        }
        await this.saveCursorIfNeeded();
        return "ok";
    }
    notifySeqWaiters() {
        const remaining = [];
        const resolved = [];
        for (let i = 0; i < this.seqWaiters.length; i += 1) {
            const waiter = this.seqWaiters[i];
            if (waiter === undefined) {
                continue;
            }
            if (this.cursorValue >= waiter.target) {
                resolved.push(waiter);
            }
            else {
                remaining.push(waiter);
            }
        }
        this.seqWaiters = remaining;
        for (let i = 0; i < resolved.length; i += 1) {
            const waiter = resolved[i];
            if (waiter !== undefined) {
                this.cleanupSeqWaiter(waiter);
                waiter.resolve();
            }
        }
    }
    notifyRedactionWaiters() {
        const remaining = [];
        const resolved = [];
        for (let i = 0; i < this.redactionWaiters.length; i += 1) {
            const waiter = this.redactionWaiters[i];
            if (waiter === undefined) {
                continue;
            }
            if (this.isRedactedSeq(waiter.seq)) {
                resolved.push(waiter);
            }
            else {
                remaining.push(waiter);
            }
        }
        this.redactionWaiters = remaining;
        for (let i = 0; i < resolved.length; i += 1) {
            const waiter = resolved[i];
            if (waiter !== undefined) {
                this.cleanupRedactionWaiter(waiter);
                waiter.resolve();
            }
        }
    }
    async drainContiguousAcks(epoch) {
        while (this.isActive(epoch)) {
            const nextSeq = this.cursorValue + 1;
            const pending = this.senderAcks.get(nextSeq);
            if (pending === undefined) {
                return true;
            }
            const result = await this.commitMessage(pending, epoch, true);
            if (result === "ok") {
                continue;
            }
            return false;
        }
        return false;
    }
    async runForward(epoch) {
        if (!(await this.drainContiguousAcks(epoch))) {
            return;
        }
        if (!this.isActive(epoch)) {
            return;
        }
        if (!this.forwardDue && this.maxHintSeq <= this.cursorValue) {
            return;
        }
        while (this.isActive(epoch) && (this.forwardDue || this.maxHintSeq > this.cursorValue)) {
            let response;
            try {
                response = await this.client.getHistory(this.conversationId, { limit: this.pageLimit, after: this.cursorValue }, { signal: this.lifetimeCancel.signal });
            }
            catch (error) {
                if (!this.isActive(epoch)) {
                    return;
                }
                if (isTerminalHttpFailure(error)) {
                    this.failTerminal(error);
                    return;
                }
                if (isCursorAheadError(error) || isSyncGapFailure(error)) {
                    this.failTerminal(error);
                    return;
                }
                this.emitError(error, false);
                this.scheduleCallbackRetry();
                return;
            }
            if (!this.isActive(epoch)) {
                return;
            }
            if (response.last_seq < this.cursorValue) {
                this.failTerminal(new errors_js_1.CursorAheadError(this.cursorValue, response.last_seq));
                return;
            }
            const page = response.messages;
            const superseded = [];
            for (let i = 0; i < page.length; i += 1) {
                const msg = page[i];
                if (msg === undefined) {
                    continue;
                }
                superseded.push(msg);
                if (msg.seq <= this.cursorValue) {
                    this.senderAcks.delete(msg.seq);
                }
                else if (this.senderAcks.has(msg.seq)) {
                    this.senderAcks.set(msg.seq, msg);
                }
            }
            const beforeCursor = this.cursorValue;
            for (let i = 0; i < superseded.length; i += 1) {
                const msg = superseded[i];
                if (msg === undefined) {
                    continue;
                }
                if (msg.seq <= this.cursorValue) {
                    this.senderAcks.delete(msg.seq);
                    continue;
                }
                if (msg.seq !== this.cursorValue + 1) {
                    this.failTerminal(new errors_js_1.SyncGapError("history gap: cursor " + this.cursorValue + ", received seq " + msg.seq));
                    return;
                }
                this.senderAcks.delete(msg.seq);
                const result = await this.commitMessage(msg, epoch, false);
                if (result === "retry") {
                    return;
                }
                if (result === "aborted") {
                    return;
                }
                if (!(await this.drainContiguousAcks(epoch))) {
                    return;
                }
            }
            if (!this.isActive(epoch)) {
                return;
            }
            const progressed = this.cursorValue > beforeCursor;
            if (page.length < this.pageLimit) {
                if (this.maxHintSeq > this.cursorValue) {
                    if (!progressed) {
                        this.forwardEmptyRetries += 1;
                        if (this.forwardEmptyRetries > this.maxEmptyRetries) {
                            this.failTerminal(new errors_js_1.SyncGapError("history stalled below hint seq " +
                                this.maxHintSeq +
                                " at cursor " +
                                this.cursorValue));
                            return;
                        }
                        this.scheduleEmptyRetry();
                        return;
                    }
                    this.forwardEmptyRetries = 0;
                    continue;
                }
                this.forwardDue = false;
                this.forwardEmptyRetries = 0;
                return;
            }
            if (!progressed) {
                if (this.maxHintSeq > this.cursorValue) {
                    this.forwardEmptyRetries += 1;
                    if (this.forwardEmptyRetries > this.maxEmptyRetries) {
                        this.failTerminal(new errors_js_1.SyncGapError("history stalled below hint seq " +
                            this.maxHintSeq +
                            " at cursor " +
                            this.cursorValue));
                        return;
                    }
                    this.scheduleEmptyRetry();
                    return;
                }
                this.forwardDue = false;
                return;
            }
            this.forwardEmptyRetries = 0;
        }
    }
    async runRedaction(seq, epoch) {
        if (!this.isActive(epoch)) {
            return;
        }
        if (this.isRedactedSeq(seq)) {
            this.redactionSeqs.delete(seq);
            this.redactionAttempts.delete(seq);
            return;
        }
        let response;
        try {
            response = await this.client.getHistory(this.conversationId, { limit: 1, after: seq - 1 }, { signal: this.lifetimeCancel.signal });
        }
        catch (error) {
            if (!this.isActive(epoch)) {
                return;
            }
            if (isTerminalHttpFailure(error)) {
                this.failTerminal(error);
                return;
            }
            if (isCursorAheadError(error) || isSyncGapFailure(error)) {
                this.failTerminal(error);
                return;
            }
            this.emitError(error, false);
            this.scheduleCallbackRetry();
            return;
        }
        if (!this.isActive(epoch)) {
            return;
        }
        if (response.last_seq < this.cursorValue) {
            this.failTerminal(new errors_js_1.CursorAheadError(this.cursorValue, response.last_seq));
            return;
        }
        const candidate = response.messages.length > 0 ? response.messages[0] : undefined;
        if (candidate !== undefined && candidate.seq === seq && isTombstone(candidate)) {
            try {
                const proceed = await this.invokeCallback(this.onRedaction, candidate, epoch);
                if (!proceed) {
                    return;
                }
            }
            catch (error) {
                if (!this.stoppedFlag && this.terminal === null) {
                    this.emitError(error, false);
                    this.scheduleCallbackRetry();
                }
                return;
            }
            if (!this.isActive(epoch)) {
                return;
            }
            this.cache.set(seq, candidate);
            this.redactedApplied.add(seq);
            this.redactionSeqs.delete(seq);
            this.redactionAttempts.delete(seq);
            this.callbackRetryAttempt = 0;
            this.notifyRedactionWaiters();
            return;
        }
        const previousAttempts = this.redactionAttempts.get(seq);
        const attempts = (previousAttempts === undefined ? 0 : previousAttempts) + 1;
        this.redactionAttempts.set(seq, attempts);
        if (attempts > this.maxEmptyRetries) {
            this.failTerminal(new errors_js_1.SyncGapError("history did not show the redaction of seq " + seq + " after retries"));
            return;
        }
        this.scheduleEmptyRetry();
    }
    async runHeal(epoch) {
        if (!this.isActive(epoch)) {
            return;
        }
        if (this.onRedaction === undefined) {
            this.healDue = false;
            this.coldHealActive = false;
            this.coldHealPending = false;
            this.postColdHealStart = null;
            return;
        }
        if (!this.healDue &&
            !this.coldHealActive &&
            !this.coldHealPending &&
            this.postColdHealStart === null) {
            return;
        }
        this.healDue = false;
        if (this.coldHealActive || this.coldHealPending || this.postColdHealStart !== null) {
            if (this.coldHealPending) {
                this.coldHealPending = false;
                this.coldHealActive = true;
                this.coldHealAnchor = null;
                this.coldHealBefore = this.coldHealCursor + 1;
            }
            if (this.coldHealActive) {
                const coldOk = await this.coldReloadHeal(epoch);
                if (!coldOk) {
                    if (!this.isActive(epoch)) {
                        return;
                    }
                    if (!this.healDue) {
                        this.healDue = true;
                    }
                    return;
                }
                if (this.cursorValue > this.coldHealCursor) {
                    this.postColdHealStart = this.coldHealCursor;
                }
            }
            if (this.postColdHealStart !== null) {
                const rangeStart = this.postColdHealStart;
                const rangeTarget = this.cursorValue;
                const rangeOk = rangeTarget > rangeStart
                    ? await this.refetchRecentRange(rangeStart, rangeTarget, epoch)
                    : true;
                if (!rangeOk) {
                    if (!this.isActive(epoch)) {
                        return;
                    }
                    if (!this.healDue) {
                        this.healDue = true;
                    }
                    return;
                }
                this.postColdHealStart = null;
            }
            this.healAnchor = null;
            return;
        }
        const anchorCandidate = this.healAnchor !== null ? this.healAnchor : this.newestCreatedAt;
        if (anchorCandidate !== null) {
            const recent = [];
            this.cache.forEach((message, seq) => {
                if (seq > this.cursorValue || isTombstone(message)) {
                    return;
                }
                const ts = parseMessageTimestamp(message);
                if (ts === null) {
                    return;
                }
                if (meetsHealLowerBound(ts, anchorCandidate, this.healWindowMicros)) {
                    recent.push({ seq, ts });
                }
            });
            if (recent.length > 0) {
                recent.sort((left, right) => left.seq - right.seq);
                const target = recent[recent.length - 1];
                const first = recent[0];
                if (target !== undefined && first !== undefined) {
                    const ok = await this.refetchRecentRange(first.seq - 1, target.seq, epoch);
                    if (ok) {
                        this.healAnchor = null;
                        return;
                    }
                    if (!this.isActive(epoch)) {
                        return;
                    }
                    if (this.healDue) {
                        return;
                    }
                    this.healDue = true;
                    this.noteHealAnchorValue(anchorCandidate);
                    return;
                }
            }
            if (this.cache.size === 0 && this.cursorValue > 0) {
                const ok = await this.coldReloadHeal(epoch);
                if (ok) {
                    this.healAnchor = null;
                    return;
                }
                if (!this.isActive(epoch)) {
                    return;
                }
                if (this.healDue) {
                    return;
                }
                this.healDue = true;
                return;
            }
            this.healDue = false;
            this.healAnchor = null;
            return;
        }
        if (this.cache.size === 0 && this.cursorValue > 0) {
            const ok = await this.coldReloadHeal(epoch);
            if (ok) {
                this.healAnchor = null;
                return;
            }
            if (!this.isActive(epoch)) {
                return;
            }
            if (this.healDue) {
                return;
            }
            this.healDue = true;
            return;
        }
        this.healDue = false;
        this.healAnchor = null;
    }
    noteHealAnchorValue(anchor) {
        if (this.healAnchor === null || (0, timestamp_js_1.compareTimestamps)(anchor, this.healAnchor) < 0) {
            this.healAnchor = anchor;
        }
    }
    async refetchRecentRange(startProbe, targetSeq, epoch) {
        let probe = startProbe;
        while (probe < targetSeq) {
            let response;
            try {
                response = await this.client.getHistory(this.conversationId, { limit: this.pageLimit, after: probe }, { signal: this.lifetimeCancel.signal });
            }
            catch (error) {
                if (!this.isActive(epoch)) {
                    return false;
                }
                if (isTerminalHttpFailure(error) || isCursorAheadError(error) || isSyncGapFailure(error)) {
                    this.failTerminal(error);
                    return false;
                }
                this.emitError(error, false);
                this.scheduleCallbackRetry();
                return false;
            }
            if (!this.isActive(epoch)) {
                return false;
            }
            if (response.last_seq < this.cursorValue) {
                this.failTerminal(new errors_js_1.CursorAheadError(this.cursorValue, response.last_seq));
                return false;
            }
            const page = response.messages;
            if (page.length === 0) {
                return true;
            }
            for (let i = 0; i < page.length; i += 1) {
                const message = page[i];
                if (message === undefined) {
                    continue;
                }
                if (message.seq > targetSeq) {
                    return true;
                }
                if (message.seq <= probe) {
                    this.failTerminal(new errors_js_1.SyncGapError("history did not advance during redaction healing"));
                    return false;
                }
                if (isTombstone(message)) {
                    if (!this.isRedactedSeq(message.seq)) {
                        try {
                            const proceed = await this.invokeCallback(this.onRedaction, message, epoch);
                            if (!proceed) {
                                return false;
                            }
                        }
                        catch (error) {
                            if (!this.isActive(epoch)) {
                                return false;
                            }
                            this.emitError(error, false);
                            this.scheduleCallbackRetry();
                            return false;
                        }
                        if (!this.isActive(epoch)) {
                            return false;
                        }
                        this.cache.set(message.seq, message);
                        this.redactedApplied.add(message.seq);
                        this.redactionSeqs.delete(message.seq);
                        this.notifyRedactionWaiters();
                    }
                }
                else {
                    this.cache.set(message.seq, message);
                    const ts = parseMessageTimestamp(message);
                    if (ts !== null) {
                        this.noteNewestTimestamp(ts);
                    }
                }
                probe = message.seq;
            }
            if (page.length < this.pageLimit) {
                return true;
            }
        }
        return true;
    }
    async coldReloadHeal(epoch) {
        if (!this.coldHealActive) {
            this.coldHealActive = true;
            this.coldHealAnchor = null;
            this.coldHealBefore = this.coldHealPending
                ? this.coldHealCursor + 1
                : this.cursorValue + 1;
        }
        let before = this.coldHealBefore;
        while (before > 1) {
            let response;
            try {
                response = await this.client.getHistory(this.conversationId, { limit: this.pageLimit, before }, { signal: this.lifetimeCancel.signal });
            }
            catch (error) {
                if (!this.isActive(epoch)) {
                    return false;
                }
                if (isTerminalHttpFailure(error) || isCursorAheadError(error) || isSyncGapFailure(error)) {
                    this.coldHealActive = false;
                    this.failTerminal(error);
                    return false;
                }
                this.emitError(error, false);
                this.scheduleCallbackRetry();
                return false;
            }
            if (!this.isActive(epoch)) {
                return false;
            }
            if (response.last_seq < this.cursorValue) {
                this.coldHealActive = false;
                this.failTerminal(new errors_js_1.CursorAheadError(this.cursorValue, response.last_seq));
                return false;
            }
            const page = response.messages;
            if (page.length === 0) {
                break;
            }
            if (this.coldHealAnchor === null) {
                const last = page[page.length - 1];
                if (last === undefined) {
                    break;
                }
                const lastTs = parseMessageTimestamp(last);
                if (lastTs === null) {
                    this.coldHealActive = false;
                    this.failTerminal(new errors_js_1.ProtocolError("invalid_timestamp", "history message has invalid created_at"));
                    return false;
                }
                this.coldHealAnchor = lastTs;
            }
            const anchor = this.coldHealAnchor;
            const first = page[0];
            if (first === undefined) {
                break;
            }
            if (first.seq >= before) {
                this.coldHealActive = false;
                this.failTerminal(new errors_js_1.SyncGapError("history did not move backwards during redaction healing"));
                return false;
            }
            let oldestTimestamp = null;
            for (let i = 0; i < page.length; i += 1) {
                const message = page[i];
                if (message === undefined) {
                    continue;
                }
                const ts = parseMessageTimestamp(message);
                if (ts === null) {
                    this.coldHealActive = false;
                    this.failTerminal(new errors_js_1.ProtocolError("invalid_timestamp", "history message has invalid created_at"));
                    return false;
                }
                if (i === 0) {
                    oldestTimestamp = ts;
                }
                this.noteNewestTimestamp(ts);
                if (!meetsHealLowerBound(ts, anchor, this.healWindowMicros)) {
                    continue;
                }
                if (isTombstone(message)) {
                    if (!this.isRedactedSeq(message.seq)) {
                        try {
                            const proceed = await this.invokeCallback(this.onRedaction, message, epoch);
                            if (!proceed) {
                                return false;
                            }
                        }
                        catch (error) {
                            if (!this.isActive(epoch)) {
                                return false;
                            }
                            this.emitError(error, false);
                            this.scheduleCallbackRetry();
                            return false;
                        }
                        if (!this.isActive(epoch)) {
                            return false;
                        }
                    }
                    this.cache.set(message.seq, message);
                    this.redactedApplied.add(message.seq);
                    this.redactionSeqs.delete(message.seq);
                    this.notifyRedactionWaiters();
                }
                else {
                    this.cache.set(message.seq, message);
                }
            }
            if (page.length < this.pageLimit ||
                first.seq <= 1 ||
                oldestTimestamp === null ||
                !meetsHealLowerBound(oldestTimestamp, anchor, this.healWindowMicros)) {
                break;
            }
            this.coldHealBefore = first.seq;
            before = first.seq;
        }
        this.coldHealActive = false;
        this.coldHealAnchor = null;
        this.coldHealBefore = this.cursorValue + 1;
        return true;
    }
    async runOpaqueProbe(epoch) {
        while (this.isActive(epoch)) {
            let response;
            try {
                response = await this.client.getHistory(this.conversationId, { limit: this.pageLimit, after: this.cursorValue }, { signal: this.lifetimeCancel.signal });
            }
            catch (error) {
                if (!this.isActive(epoch)) {
                    return;
                }
                if (isTerminalHttpFailure(error) || isCursorAheadError(error) || isSyncGapFailure(error)) {
                    this.failTerminal(error);
                    return;
                }
                this.emitError(error, false);
                return;
            }
            if (!this.isActive(epoch)) {
                return;
            }
            if (response.last_seq < this.cursorValue) {
                this.failTerminal(new errors_js_1.CursorAheadError(this.cursorValue, response.last_seq));
                return;
            }
            const page = response.messages;
            const beforeCursor = this.cursorValue;
            for (let i = 0; i < page.length; i += 1) {
                const message = page[i];
                if (message === undefined) {
                    continue;
                }
                if (message.seq <= this.cursorValue) {
                    continue;
                }
                if (message.seq !== this.cursorValue + 1) {
                    this.failTerminal(new errors_js_1.SyncGapError("history gap: cursor " + this.cursorValue + ", received seq " + message.seq));
                    return;
                }
                const result = await this.commitMessage(message, epoch, false);
                if (result === "retry") {
                    return;
                }
                if (result === "aborted") {
                    return;
                }
            }
            if (page.length < this.pageLimit || this.cursorValue === beforeCursor) {
                return;
            }
        }
    }
    recordSentMessage(message) {
        this.assertNotDelivering();
        if (this.stoppedFlag || this.terminal !== null) {
            return false;
        }
        const seq = localMessageSeq(message);
        if (seq <= this.cursorValue) {
            this.senderAcks.delete(seq);
            return false;
        }
        if (!this.senderAcks.has(seq) && this.senderAcks.size >= 256) {
            const oldestKey = this.senderAcks.keys().next();
            if (!oldestKey.done) {
                this.senderAcks.delete(oldestKey.value);
            }
        }
        this.senderAcks.set(seq, message);
        if (seq > this.cursorValue + 1) {
            this.forwardDue = true;
        }
        if (this.cursorLoadedFlag) {
            this.schedulePump();
        }
        return true;
    }
    removeSeqWaiter(waiter) {
        const index = this.seqWaiters.indexOf(waiter);
        if (index >= 0) {
            this.seqWaiters.splice(index, 1);
        }
        this.cleanupSeqWaiter(waiter);
    }
    removeRedactionWaiter(waiter) {
        const index = this.redactionWaiters.indexOf(waiter);
        if (index >= 0) {
            this.redactionWaiters.splice(index, 1);
        }
        this.cleanupRedactionWaiter(waiter);
    }
    waitForSeq(targetSeq, options) {
        this.assertNotDelivering();
        if (!Number.isSafeInteger(targetSeq) || targetSeq < 0) {
            return Promise.reject(new errors_js_1.ValidationError("target seq must be a non-negative safe integer"));
        }
        let timeoutMs = 10000;
        let signal;
        if (typeof options === "number") {
            timeoutMs = options;
        }
        else if (options !== undefined) {
            if (options.timeoutMs !== undefined) {
                timeoutMs = options.timeoutMs;
            }
            signal = options.signal;
        }
        if (signal !== undefined && signal.cancelled) {
            return Promise.reject(new errors_js_1.TransportError("cancelled"));
        }
        if (this.cursorValue >= targetSeq) {
            return Promise.resolve();
        }
        if (this.terminal !== null) {
            return Promise.reject(this.terminal);
        }
        if (this.stoppedFlag) {
            return Promise.reject(this.stopReason === null ? new errors_js_1.DisposedError("RoomSyncer stopped") : this.stopReason);
        }
        return new Promise((resolve, reject) => {
            const waiter = {
                target: targetSeq,
                resolve,
                reject,
                timerArmed: false,
                timerHandle: null,
                unsubscribe: null,
            };
            if (timeoutMs > 0) {
                waiter.timerArmed = true;
                const epoch = this.epoch;
                waiter.timerHandle = this.clock.setTimer(() => {
                    waiter.timerArmed = false;
                    waiter.timerHandle = null;
                    this.removeSeqWaiter(waiter);
                    if (this.isActive(epoch)) {
                        reject(new Error("timed out waiting for seq " + targetSeq + " (cursor " + this.cursorValue + ")"));
                    }
                    else {
                        reject(this.terminal !== null
                            ? this.terminal
                            : this.stopReason === null
                                ? new errors_js_1.DisposedError("RoomSyncer stopped")
                                : this.stopReason);
                    }
                }, timeoutMs);
            }
            if (signal !== undefined) {
                waiter.unsubscribe = signal.onCancel(() => {
                    this.removeSeqWaiter(waiter);
                    reject(new errors_js_1.TransportError("cancelled"));
                });
            }
            this.seqWaiters.push(waiter);
            if (this.cursorValue >= targetSeq) {
                this.removeSeqWaiter(waiter);
                resolve();
            }
        });
    }
    waitForRedaction(seq, options) {
        this.assertNotDelivering();
        if (!Number.isSafeInteger(seq) || seq < 1) {
            return Promise.reject(new errors_js_1.ValidationError("redaction seq must be a positive safe integer"));
        }
        let timeoutMs = 10000;
        let signal;
        if (typeof options === "number") {
            timeoutMs = options;
        }
        else if (options !== undefined) {
            if (options.timeoutMs !== undefined) {
                timeoutMs = options.timeoutMs;
            }
            signal = options.signal;
        }
        if (signal !== undefined && signal.cancelled) {
            return Promise.reject(new errors_js_1.TransportError("cancelled"));
        }
        if (this.isRedactedSeq(seq)) {
            return Promise.resolve();
        }
        if (this.terminal !== null) {
            return Promise.reject(this.terminal);
        }
        if (this.stoppedFlag) {
            return Promise.reject(this.stopReason === null ? new errors_js_1.DisposedError("RoomSyncer stopped") : this.stopReason);
        }
        return new Promise((resolve, reject) => {
            const waiter = {
                seq,
                resolve,
                reject,
                timerArmed: false,
                timerHandle: null,
                unsubscribe: null,
            };
            if (timeoutMs > 0) {
                waiter.timerArmed = true;
                const epoch = this.epoch;
                waiter.timerHandle = this.clock.setTimer(() => {
                    waiter.timerArmed = false;
                    waiter.timerHandle = null;
                    this.removeRedactionWaiter(waiter);
                    if (this.isActive(epoch)) {
                        reject(new Error("timed out waiting for redaction of seq " + seq));
                    }
                    else {
                        reject(this.terminal !== null
                            ? this.terminal
                            : this.stopReason === null
                                ? new errors_js_1.DisposedError("RoomSyncer stopped")
                                : this.stopReason);
                    }
                }, timeoutMs);
            }
            if (signal !== undefined) {
                waiter.unsubscribe = signal.onCancel(() => {
                    this.removeRedactionWaiter(waiter);
                    reject(new errors_js_1.TransportError("cancelled"));
                });
            }
            this.redactionWaiters.push(waiter);
            if (this.isRedactedSeq(seq)) {
                this.removeRedactionWaiter(waiter);
                resolve();
            }
        });
    }
}
exports.RoomSyncer = RoomSyncer;
function errorNameIs(error, kind) {
    if (error === null || typeof error !== "object") {
        return false;
    }
    const record = error;
    return record[Symbol.for("campusly.messaging.error.kind")] === kind;
}
