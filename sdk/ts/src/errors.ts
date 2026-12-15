const BRAND_SYMBOL_KEY = "campusly.messaging.error";
const KIND_SYMBOL_KEY = "campusly.messaging.error.kind";
const BRAND = Symbol.for(BRAND_SYMBOL_KEY);
const KIND = Symbol.for(KIND_SYMBOL_KEY);

function markError(target: Error, kind: string): void {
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

function isBranded(value: unknown): value is Error {
  if (value === null || typeof value !== "object") {
    return false;
  }
  const record = value as { [key: PropertyKey]: unknown };
  return record[BRAND] === true;
}

function kindOf(value: unknown): string | null {
  if (value === null || typeof value !== "object") {
    return null;
  }
  const record = value as { [key: PropertyKey]: unknown };
  const kind = record[KIND];
  return typeof kind === "string" ? kind : null;
}

export class SdkError extends Error {
  terminal: boolean;

  constructor(message: string, kind: string) {
    super(message);
    this.name = kind;
    this.terminal = false;
    Object.setPrototypeOf(this, new.target.prototype);
    markError(this, kind);
  }
}

export class MessagingError extends SdkError {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message?: string) {
    super(message === undefined ? `Messaging HTTP ${status}: ${code}` : message, "MessagingError");
    this.status = status;
    this.code = code;
  }
}

export type ProtocolErrorCode =
  | "unsafe_integer"
  | "invalid_response"
  | "invalid_frame"
  | "invalid_timestamp"
  | string;

export class ProtocolError extends SdkError {
  readonly code: string;

  constructor(code: ProtocolErrorCode, message?: string) {
    super(message === undefined ? `Protocol error: ${code}` : message, "ProtocolError");
    this.code = code;
  }
}

export type TransportErrorKind = "network" | "timeout" | "cancelled";

export class TransportError extends SdkError {
  readonly kind: TransportErrorKind;
  readonly cause?: unknown | undefined;

  constructor(kind: TransportErrorKind, cause?: unknown, message?: string) {
    super(
      message === undefined ? `Transport error: ${kind}` : message,
      "TransportError",
    );
    this.kind = kind;
    if (cause !== undefined) {
      this.cause = cause;
    }
  }
}

export interface WebSocketClosedOptions {
  readonly opened?: boolean | undefined;
  readonly staleToken?: boolean | undefined;
}

export class WebSocketClosedError extends SdkError {
  readonly code: number;
  readonly reason: string;
  readonly opened: boolean;
  readonly staleToken: boolean;

  constructor(
    code: number,
    reason?: string,
    options?: WebSocketClosedOptions | boolean,
  ) {
    let opened = false;
    let staleToken = false;
    if (typeof options === "boolean") {
      opened = options;
    } else if (options !== undefined) {
      if (options.opened === true) {
        opened = true;
      }
      if (options.staleToken === true) {
        staleToken = true;
      }
    }
    const cleanReason = reason === undefined ? "" : reason;
    super(
      `WebSocket closed: ${code}${cleanReason === "" ? "" : " " + cleanReason}`,
      "WebSocketClosedError",
    );
    this.code = code;
    this.reason = cleanReason;
    this.opened = opened;
    this.staleToken = staleToken;
  }
}

export class SyncGapError extends SdkError {
  constructor(message?: string) {
    super(message === undefined ? "Canonical history gap" : message, "SyncGapError");
  }
}

export class CursorAheadError extends SdkError {
  readonly cursor: number;
  readonly serverLastSeq: number;
  readonly code: string;

  constructor(cursor: number, serverLastSeq: number, message?: string) {
    super(
      message === undefined
        ? `Local cursor ${cursor} is ahead of server last_seq ${serverLastSeq}`
        : message,
      "CursorAheadError",
    );
    this.cursor = cursor;
    this.serverLastSeq = serverLastSeq;
    this.code = "cursor_ahead";
  }
}

export class ReentrancyError extends SdkError {
  constructor(message?: string) {
    super(
      message === undefined
        ? "Reentrant RoomSyncer call from a delivery callback"
        : message,
      "ReentrancyError",
    );
  }
}

export class TokenShapeError extends SdkError {
  constructor(message?: string) {
    super(message === undefined ? "Invalid messaging token shape" : message, "TokenShapeError");
  }
}

export class TokenUnavailableError extends SdkError {
  readonly cause?: unknown | undefined;

  constructor(cause?: unknown, message?: string) {
    super(
      message === undefined ? "No valid messaging token is available" : message,
      "TokenUnavailableError",
    );
    if (cause !== undefined) {
      this.cause = cause;
    }
  }
}

export class StaleTokenError extends SdkError {
  constructor(message?: string) {
    super(message === undefined ? "Token provider returned a rejected token" : message, "StaleTokenError");
  }
}

export class AuthRejectedError extends SdkError {
  readonly attempts: number;
  readonly code: string;

  constructor(attempts: number, message?: string) {
    super(
      message === undefined
        ? `WebSocket authentication was rejected ${attempts} consecutive times`
        : message,
      "AuthRejectedError",
    );
    this.attempts = attempts;
    this.code = "auth_rejected";
  }
}

export class DisposedError extends SdkError {
  constructor(message?: string) {
    super(message === undefined ? "Session or resource has been disposed" : message, "DisposedError");
  }
}

export class ValidationError extends SdkError {
  readonly code: string;
  readonly reason: string;

  constructor(reason: string) {
    super(reason, "ValidationError");
    this.code = "validation_error";
    this.reason = reason;
  }
}

export function isMessagingError(value: unknown): value is MessagingError {
  return (
    isBranded(value) &&
    kindOf(value) === "MessagingError" &&
    typeof (value as MessagingError).status === "number" &&
    typeof (value as MessagingError).code === "string"
  );
}

export function isProtocolError(value: unknown): value is ProtocolError {
  return isBranded(value) && kindOf(value) === "ProtocolError" && typeof (value as ProtocolError).code === "string";
}

export function isTransportError(value: unknown): value is TransportError {
  return isBranded(value) && kindOf(value) === "TransportError" && typeof (value as TransportError).kind === "string";
}

export function isWebSocketClosedError(value: unknown): value is WebSocketClosedError {
  return isBranded(value) && kindOf(value) === "WebSocketClosedError" && typeof (value as WebSocketClosedError).code === "number";
}

export function isSyncGapError(value: unknown): value is SyncGapError {
  return isBranded(value) && kindOf(value) === "SyncGapError";
}

export function isCursorAheadError(value: unknown): value is CursorAheadError {
  return isBranded(value) && kindOf(value) === "CursorAheadError" && typeof (value as CursorAheadError).cursor === "number";
}

export function isReentrancyError(value: unknown): value is ReentrancyError {
  return isBranded(value) && kindOf(value) === "ReentrancyError";
}

export function isTokenShapeError(value: unknown): value is TokenShapeError {
  return isBranded(value) && kindOf(value) === "TokenShapeError";
}

export function isTokenUnavailableError(value: unknown): value is TokenUnavailableError {
  return isBranded(value) && kindOf(value) === "TokenUnavailableError";
}

export function isStaleTokenError(value: unknown): value is StaleTokenError {
  return isBranded(value) && kindOf(value) === "StaleTokenError";
}

export function isAuthRejectedError(value: unknown): value is AuthRejectedError {
  return isBranded(value) && kindOf(value) === "AuthRejectedError" && typeof (value as AuthRejectedError).attempts === "number";
}

export function isDisposedError(value: unknown): value is DisposedError {
  return isBranded(value) && kindOf(value) === "DisposedError";
}

export function isValidationError(value: unknown): value is ValidationError {
  return isBranded(value) && kindOf(value) === "ValidationError";
}
