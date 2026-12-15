import type { CancelSignal } from "./clock.js";
import { ValidationError } from "./errors.js";

export interface HttpRequest {
  readonly method: string;
  readonly url: string;
  readonly headers: Record<string, string>;
  readonly body: string | null;
  readonly signal?: CancelSignal | undefined;
}

export interface HttpResponse {
  readonly status: number;
  readonly headers: Record<string, string>;
  readonly body: string;
}

export interface HttpTransport {
  request(req: HttpRequest): Promise<HttpResponse>;
}

export interface WsCloseEvent {
  readonly code: number;
  readonly reason: string;
  readonly opened: boolean;
}

export interface WsHandlers {
  onOpen(): void;
  onText(data: string): void;
  onNonText(): void;
  onClose(event: WsCloseEvent): void;
}

export interface WebSocketHandle {
  send(data: string): void;
  close(code?: number, reason?: string): void;
}

export interface WebSocketTransport {
  connect(url: string, handlers: WsHandlers): WebSocketHandle;
}

export interface StringStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

export interface CursorStore {
  load(key: string): Promise<number | null>;
  save(key: string, seq: number): Promise<void>;
  remove(key: string): Promise<void>;
}

export function cursorStorageKey(scope: string, conversationId: string): string {
  return "msg:v1:" + scope + ":" + conversationId;
}

export class MemoryCursorStore implements CursorStore {
  private readonly values: Map<string, number>;

  constructor() {
    this.values = new Map<string, number>();
  }

  load(key: string): Promise<number | null> {
    const value = this.values.get(key);
    return Promise.resolve(value === undefined ? null : value);
  }

  save(key: string, seq: number): Promise<void> {
    this.values.set(key, seq);
    return Promise.resolve();
  }

  remove(key: string): Promise<void> {
    this.values.delete(key);
    return Promise.resolve();
  }
}

function parseStoredCursor(raw: string): number | null {
  if (raw === "") {
    return null;
  }
  if (raw.length > 16) {
    throw new ValidationError("stored cursor is corrupt");
  }
  let index = 0;
  if (raw.charAt(0) === "0") {
    if (raw.length !== 1) {
      throw new ValidationError("stored cursor is corrupt");
    }
    return 0;
  }
  for (let i = 0; i < raw.length; i += 1) {
    const code = raw.charCodeAt(i);
    if (code < 48 || code > 57) {
      throw new ValidationError("stored cursor is corrupt");
    }
  }
  if (raw.charAt(index) === "0") {
    throw new ValidationError("stored cursor is corrupt");
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new ValidationError("stored cursor is corrupt or exceeds safe integer range");
  }
  return value;
}

export class WebStorageCursorStore implements CursorStore {
  private readonly storage: StringStorage;

  constructor(storage: StringStorage) {
    this.storage = storage;
  }

  load(key: string): Promise<number | null> {
    try {
      const raw = this.storage.getItem(key);
      if (raw === null || raw === undefined) {
        return Promise.resolve(null);
      }
      if (typeof raw !== "string") {
        return Promise.reject(new ValidationError("stored cursor is corrupt"));
      }
      const parsed = parseStoredCursor(raw);
      return Promise.resolve(parsed);
    } catch (error) {
      return Promise.reject(error instanceof Error ? error : new ValidationError("stored cursor is corrupt"));
    }
  }

  save(key: string, seq: number): Promise<void> {
    try {
      if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 0) {
        return Promise.reject(new ValidationError("cursor sequence must be a non-negative safe integer"));
      }
      this.storage.setItem(key, String(seq));
      return Promise.resolve();
    } catch (error) {
      return Promise.reject(error instanceof Error ? error : new ValidationError("cursor save failed"));
    }
  }

  remove(key: string): Promise<void> {
    try {
      this.storage.removeItem(key);
      return Promise.resolve();
    } catch (error) {
      return Promise.reject(error instanceof Error ? error : new ValidationError("cursor removal failed"));
    }
  }
}
