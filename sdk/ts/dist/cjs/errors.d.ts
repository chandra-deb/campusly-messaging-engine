export declare class SdkError extends Error {
    terminal: boolean;
    constructor(message: string, kind: string);
}
export declare class MessagingError extends SdkError {
    readonly status: number;
    readonly code: string;
    constructor(status: number, code: string, message?: string);
}
export type ProtocolErrorCode = "unsafe_integer" | "invalid_response" | "invalid_frame" | "invalid_timestamp" | string;
export declare class ProtocolError extends SdkError {
    readonly code: string;
    constructor(code: ProtocolErrorCode, message?: string);
}
export type TransportErrorKind = "network" | "timeout" | "cancelled";
export declare class TransportError extends SdkError {
    readonly kind: TransportErrorKind;
    readonly cause?: unknown | undefined;
    constructor(kind: TransportErrorKind, cause?: unknown, message?: string);
}
export interface WebSocketClosedOptions {
    readonly opened?: boolean | undefined;
    readonly staleToken?: boolean | undefined;
}
export declare class WebSocketClosedError extends SdkError {
    readonly code: number;
    readonly reason: string;
    readonly opened: boolean;
    readonly staleToken: boolean;
    constructor(code: number, reason?: string, options?: WebSocketClosedOptions | boolean);
}
export declare class SyncGapError extends SdkError {
    constructor(message?: string);
}
export declare class CursorAheadError extends SdkError {
    readonly cursor: number;
    readonly serverLastSeq: number;
    readonly code: string;
    constructor(cursor: number, serverLastSeq: number, message?: string);
}
export declare class ReentrancyError extends SdkError {
    constructor(message?: string);
}
export declare class TokenShapeError extends SdkError {
    constructor(message?: string);
}
export declare class TokenUnavailableError extends SdkError {
    readonly cause?: unknown | undefined;
    constructor(cause?: unknown, message?: string);
}
export declare class StaleTokenError extends SdkError {
    constructor(message?: string);
}
export declare class AuthRejectedError extends SdkError {
    readonly attempts: number;
    readonly code: string;
    constructor(attempts: number, message?: string);
}
export declare class DisposedError extends SdkError {
    constructor(message?: string);
}
export declare class ValidationError extends SdkError {
    readonly code: string;
    readonly reason: string;
    constructor(reason: string);
}
export declare function isMessagingError(value: unknown): value is MessagingError;
export declare function isProtocolError(value: unknown): value is ProtocolError;
export declare function isTransportError(value: unknown): value is TransportError;
export declare function isWebSocketClosedError(value: unknown): value is WebSocketClosedError;
export declare function isSyncGapError(value: unknown): value is SyncGapError;
export declare function isCursorAheadError(value: unknown): value is CursorAheadError;
export declare function isReentrancyError(value: unknown): value is ReentrancyError;
export declare function isTokenShapeError(value: unknown): value is TokenShapeError;
export declare function isTokenUnavailableError(value: unknown): value is TokenUnavailableError;
export declare function isStaleTokenError(value: unknown): value is StaleTokenError;
export declare function isAuthRejectedError(value: unknown): value is AuthRejectedError;
export declare function isDisposedError(value: unknown): value is DisposedError;
export declare function isValidationError(value: unknown): value is ValidationError;
