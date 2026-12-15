"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.ValidationError = exports.DisposedError = exports.AuthRejectedError = exports.StaleTokenError = exports.TokenUnavailableError = exports.TokenShapeError = exports.ReentrancyError = exports.CursorAheadError = exports.SyncGapError = exports.WebSocketClosedError = exports.TransportError = exports.ProtocolError = exports.MessagingError = exports.SdkError = void 0;
exports.isMessagingError = isMessagingError;
exports.isProtocolError = isProtocolError;
exports.isTransportError = isTransportError;
exports.isWebSocketClosedError = isWebSocketClosedError;
exports.isSyncGapError = isSyncGapError;
exports.isCursorAheadError = isCursorAheadError;
exports.isReentrancyError = isReentrancyError;
exports.isTokenShapeError = isTokenShapeError;
exports.isTokenUnavailableError = isTokenUnavailableError;
exports.isStaleTokenError = isStaleTokenError;
exports.isAuthRejectedError = isAuthRejectedError;
exports.isDisposedError = isDisposedError;
exports.isValidationError = isValidationError;
const BRAND_SYMBOL_KEY = "campusly.messaging.error";
const KIND_SYMBOL_KEY = "campusly.messaging.error.kind";
const BRAND = Symbol.for(BRAND_SYMBOL_KEY);
const KIND = Symbol.for(KIND_SYMBOL_KEY);
function markError(target, kind) {
    Object.defineProperty(target, BRAND, {
        value: true,
        enumerable: false,
        configurable: false,
        writable: false,
    });
    Object.defineProperty(target, KIND, {
        value: kind,
        enumerable: false,
        configurable: false,
        writable: false,
    });
}
function isBranded(value) {
    if (value === null || typeof value !== "object") {
        return false;
    }
    const record = value;
    return record[BRAND] === true;
}
function kindOf(value) {
    if (value === null || typeof value !== "object") {
        return null;
    }
    const record = value;
    const kind = record[KIND];
    return typeof kind === "string" ? kind : null;
}
class SdkError extends Error {
    constructor(message, kind) {
        super(message);
        this.name = kind;
        this.terminal = false;
        Object.setPrototypeOf(this, new.target.prototype);
        markError(this, kind);
    }
}
exports.SdkError = SdkError;
class MessagingError extends SdkError {
    constructor(status, code, message) {
        super(message === undefined ? `Messaging HTTP ${status}: ${code}` : message, "MessagingError");
        this.status = status;
        this.code = code;
    }
}
exports.MessagingError = MessagingError;
class ProtocolError extends SdkError {
    constructor(code, message) {
        super(message === undefined ? `Protocol error: ${code}` : message, "ProtocolError");
        this.code = code;
    }
}
exports.ProtocolError = ProtocolError;
class TransportError extends SdkError {
    constructor(kind, cause, message) {
        super(message === undefined ? `Transport error: ${kind}` : message, "TransportError");
        this.kind = kind;
        if (cause !== undefined) {
            this.cause = cause;
        }
    }
}
exports.TransportError = TransportError;
class WebSocketClosedError extends SdkError {
    constructor(code, reason, options) {
        let opened = false;
        let staleToken = false;
        if (typeof options === "boolean") {
            opened = options;
        }
        else if (options !== undefined) {
            if (options.opened === true) {
                opened = true;
            }
            if (options.staleToken === true) {
                staleToken = true;
            }
        }
        const cleanReason = reason === undefined ? "" : reason;
        super(`WebSocket closed: ${code}${cleanReason === "" ? "" : " " + cleanReason}`, "WebSocketClosedError");
        this.code = code;
        this.reason = cleanReason;
        this.opened = opened;
        this.staleToken = staleToken;
    }
}
exports.WebSocketClosedError = WebSocketClosedError;
class SyncGapError extends SdkError {
    constructor(message) {
        super(message === undefined ? "Canonical history gap" : message, "SyncGapError");
    }
}
exports.SyncGapError = SyncGapError;
class CursorAheadError extends SdkError {
    constructor(cursor, serverLastSeq, message) {
        super(message === undefined
            ? `Local cursor ${cursor} is ahead of server last_seq ${serverLastSeq}`
            : message, "CursorAheadError");
        this.cursor = cursor;
        this.serverLastSeq = serverLastSeq;
        this.code = "cursor_ahead";
    }
}
exports.CursorAheadError = CursorAheadError;
class ReentrancyError extends SdkError {
    constructor(message) {
        super(message === undefined
            ? "Reentrant RoomSyncer call from a delivery callback"
            : message, "ReentrancyError");
    }
}
exports.ReentrancyError = ReentrancyError;
class TokenShapeError extends SdkError {
    constructor(message) {
        super(message === undefined ? "Invalid messaging token shape" : message, "TokenShapeError");
    }
}
exports.TokenShapeError = TokenShapeError;
class TokenUnavailableError extends SdkError {
    constructor(cause, message) {
        super(message === undefined ? "No valid messaging token is available" : message, "TokenUnavailableError");
        if (cause !== undefined) {
            this.cause = cause;
        }
    }
}
exports.TokenUnavailableError = TokenUnavailableError;
class StaleTokenError extends SdkError {
    constructor(message) {
        super(message === undefined ? "Token provider returned a rejected token" : message, "StaleTokenError");
    }
}
exports.StaleTokenError = StaleTokenError;
class AuthRejectedError extends SdkError {
    constructor(attempts, message) {
        super(message === undefined
            ? `WebSocket authentication was rejected ${attempts} consecutive times`
            : message, "AuthRejectedError");
        this.attempts = attempts;
        this.code = "auth_rejected";
    }
}
exports.AuthRejectedError = AuthRejectedError;
class DisposedError extends SdkError {
    constructor(message) {
        super(message === undefined ? "Session or resource has been disposed" : message, "DisposedError");
    }
}
exports.DisposedError = DisposedError;
class ValidationError extends SdkError {
    constructor(reason) {
        super(reason, "ValidationError");
        this.code = "validation_error";
        this.reason = reason;
    }
}
exports.ValidationError = ValidationError;
function isMessagingError(value) {
    return (isBranded(value) &&
        kindOf(value) === "MessagingError" &&
        typeof value.status === "number" &&
        typeof value.code === "string");
}
function isProtocolError(value) {
    return isBranded(value) && kindOf(value) === "ProtocolError" && typeof value.code === "string";
}
function isTransportError(value) {
    return isBranded(value) && kindOf(value) === "TransportError" && typeof value.kind === "string";
}
function isWebSocketClosedError(value) {
    return isBranded(value) && kindOf(value) === "WebSocketClosedError" && typeof value.code === "number";
}
function isSyncGapError(value) {
    return isBranded(value) && kindOf(value) === "SyncGapError";
}
function isCursorAheadError(value) {
    return isBranded(value) && kindOf(value) === "CursorAheadError" && typeof value.cursor === "number";
}
function isReentrancyError(value) {
    return isBranded(value) && kindOf(value) === "ReentrancyError";
}
function isTokenShapeError(value) {
    return isBranded(value) && kindOf(value) === "TokenShapeError";
}
function isTokenUnavailableError(value) {
    return isBranded(value) && kindOf(value) === "TokenUnavailableError";
}
function isStaleTokenError(value) {
    return isBranded(value) && kindOf(value) === "StaleTokenError";
}
function isAuthRejectedError(value) {
    return isBranded(value) && kindOf(value) === "AuthRejectedError" && typeof value.attempts === "number";
}
function isDisposedError(value) {
    return isBranded(value) && kindOf(value) === "DisposedError";
}
function isValidationError(value) {
    return isBranded(value) && kindOf(value) === "ValidationError";
}
