"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.MessagingSession = void 0;
const clock_js_1 = require("./clock.js");
const client_js_1 = require("./client.js");
const errors_js_1 = require("./errors.js");
const read_seq_syncer_js_1 = require("./read_seq_syncer.js");
const room_syncer_js_1 = require("./room_syncer.js");
const token_manager_js_1 = require("./token_manager.js");
const transports_js_1 = require("./transports.js");
class MessagingSession {
    constructor(options) {
        if (options === null || typeof options !== "object") {
            throw new errors_js_1.ValidationError("MessagingSession requires options");
        }
        let tokens;
        if (options.tokens !== undefined) {
            tokens = options.tokens;
        }
        else if (options.tokenProvider !== undefined) {
            const tokenOptions = Object.assign({}, options.tokenOptions === undefined ? {} : options.tokenOptions, {
                provider: options.tokenProvider,
                clock: options.clock !== undefined
                    ? options.clock
                    : options.tokenOptions === undefined
                        ? undefined
                        : options.tokenOptions.clock,
            });
            tokens = new token_manager_js_1.TokenManager(tokenOptions);
        }
        else {
            throw new errors_js_1.ValidationError("MessagingSession requires tokens or tokenProvider");
        }
        if (options.client !== undefined) {
            if (typeof options.client !== "object" || options.client === null) {
                throw new errors_js_1.ValidationError("client must be a MessagingClient");
            }
        }
        let client;
        if (options.client !== undefined) {
            client = options.client;
        }
        else {
            if (typeof options.baseUrl !== "string" || options.baseUrl.length === 0) {
                throw new errors_js_1.ValidationError("MessagingSession requires baseUrl when client is not provided");
            }
            if (options.http === undefined ||
                options.http === null ||
                typeof options.http.request !== "function") {
                throw new errors_js_1.ValidationError("MessagingSession requires http when client is not provided");
            }
            const clientOptions = {
                baseUrl: options.baseUrl,
                http: options.http,
                tokens,
            };
            if (options.validateMetadata !== undefined) {
                clientOptions.validateMetadata = options.validateMetadata;
            }
            client = new client_js_1.MessagingClient(clientOptions);
        }
        this.tokens = tokens;
        this.client = client;
        this.wsTransport = options.ws;
        this.wsUrl = options.wsUrl;
        this.clock = options.clock === undefined ? clock_js_1.defaultClock : options.clock;
        const scope = options.scope !== undefined
            ? options.scope
            : options.cursorScope !== undefined
                ? options.cursorScope
                : "";
        this.scope = scope;
        this.cursorStore = options.cursorStore;
        this.disposedFlag = false;
        this.epoch = 0;
        this.roomSyncers = [];
        this.readSyncers = [];
        this.trackedCursorKeys = [];
    }
    get disposed() {
        return this.disposedFlag;
    }
    createRoomSyncer(conversationId, options) {
        if (this.disposedFlag) {
            throw new errors_js_1.DisposedError("MessagingSession has been disposed");
        }
        const opts = Object.assign({}, options === undefined ? {} : options);
        if (opts.conversationId === undefined) {
            opts.conversationId = conversationId;
        }
        if (opts.client === undefined) {
            opts.client = this.client;
        }
        if (opts.ws === undefined) {
            if (this.wsTransport === undefined) {
                throw new errors_js_1.ValidationError("MessagingSession has no WebSocket transport");
            }
            opts.ws = this.wsTransport;
        }
        if (opts.wsUrl === undefined) {
            if (this.wsUrl === undefined) {
                throw new errors_js_1.ValidationError("MessagingSession has no wsUrl");
            }
            opts.wsUrl = this.wsUrl;
        }
        if (opts.tokens === undefined && opts.tokenProvider === undefined) {
            opts.tokens = this.tokens;
        }
        if (opts.clock === undefined) {
            opts.clock = this.clock;
        }
        if (opts.cursorStore === undefined && this.cursorStore !== undefined) {
            opts.cursorStore = this.cursorStore;
        }
        if (opts.cursorScope === undefined && opts.scope === undefined) {
            opts.cursorScope = this.scope;
        }
        const syncer = new room_syncer_js_1.RoomSyncer(opts);
        this.roomSyncers.push(syncer);
        if (opts.cursorStore !== undefined) {
            const scope = opts.cursorScope !== undefined
                ? opts.cursorScope
                : opts.scope !== undefined
                    ? opts.scope
                    : this.scope;
            this.trackedCursorKeys.push({
                store: opts.cursorStore,
                key: (0, transports_js_1.cursorStorageKey)(scope, conversationId),
            });
        }
        return syncer;
    }
    createReadSeqSyncer(conversationId, options) {
        if (this.disposedFlag) {
            throw new errors_js_1.DisposedError("MessagingSession has been disposed");
        }
        const opts = Object.assign({}, options === undefined ? {} : options);
        if (opts.conversationId === undefined) {
            opts.conversationId = conversationId;
        }
        if (opts.client === undefined) {
            opts.client = this.client;
        }
        if (opts.clock === undefined) {
            opts.clock = this.clock;
        }
        const syncer = new read_seq_syncer_js_1.ReadSeqSyncer(opts);
        this.readSyncers.push(syncer);
        return syncer;
    }
    async dispose(options) {
        if (this.disposedFlag) {
            return;
        }
        this.disposedFlag = true;
        this.epoch += 1;
        for (let i = 0; i < this.roomSyncers.length; i += 1) {
            const syncer = this.roomSyncers[i];
            if (syncer !== undefined) {
                syncer.stop();
            }
        }
        const stopPromises = [];
        for (let i = 0; i < this.readSyncers.length; i += 1) {
            const syncer = this.readSyncers[i];
            if (syncer !== undefined) {
                stopPromises.push(syncer.stop().then(() => undefined, () => undefined));
            }
        }
        await Promise.all(stopPromises);
        this.tokens.dispose();
        if (options !== undefined && options.forgetCursors === true) {
            const removePromises = [];
            for (let i = 0; i < this.trackedCursorKeys.length; i += 1) {
                const entry = this.trackedCursorKeys[i];
                if (entry !== undefined) {
                    removePromises.push(entry.store.remove(entry.key).then(() => undefined, () => undefined));
                }
            }
            await Promise.all(removePromises);
        }
    }
}
exports.MessagingSession = MessagingSession;
