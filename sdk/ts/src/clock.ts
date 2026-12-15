declare function setTimeout(handler: () => void, timeout?: number): unknown;
declare function clearTimeout(handle: unknown): void;

export interface CancelSignal {
  readonly cancelled: boolean;
  readonly reason?: unknown;
  onCancel(listener: () => void): () => void;
}

export interface CancelSource {
  readonly signal: CancelSignal;
  cancel(reason?: unknown): void;
}

export function createCancelSource(): CancelSource {
  let cancelled = false;
  let cancelReason: unknown = undefined;
  const listeners: Array<() => void> = [];

  const signal: CancelSignal = {
    get cancelled(): boolean {
      return cancelled;
    },
    get reason(): unknown {
      return cancelReason;
    },
    onCancel(listener: () => void): () => void {
      if (cancelled) {
        listener();
        return () => undefined;
      }
      listeners.push(listener);
      let active = true;
      return () => {
        if (!active) {
          return;
        }
        active = false;
        const index = listeners.indexOf(listener);
        if (index >= 0) {
          listeners.splice(index, 1);
        }
      };
    },
  };

  return {
    signal,
    cancel(reason?: unknown): void {
      if (cancelled) {
        return;
      }
      cancelled = true;
      cancelReason = reason;
      const pending = listeners.slice();
      listeners.length = 0;
      for (let i = 0; i < pending.length; i += 1) {
        const listener = pending[i];
        if (listener !== undefined) {
          try {
            listener();
          } catch {
            // Cancellation listeners are best-effort and must not block stop().
          }
        }
      }
    },
  };
}

export interface Clock {
  monotonicMs(): number;
  wallNowMs(): number;
  setTimer(callback: () => void, ms: number): unknown;
  clearTimer(handle: unknown): void;
  random(): number;
}

let lastDefaultWall: number | null = null;
let lastDefaultMono = 0;

export const defaultClock: Clock = {
  monotonicMs(): number {
    const now = Date.now();
    if (lastDefaultWall === null) {
      lastDefaultWall = now;
      lastDefaultMono = now;
      return lastDefaultMono;
    }
    const delta = now - lastDefaultWall;
    lastDefaultWall = now;
    if (delta > 0) {
      lastDefaultMono += delta;
    }
    return lastDefaultMono;
  },
  wallNowMs(): number {
    return Date.now();
  },
  setTimer(callback: () => void, ms: number): unknown {
    return setTimeout(callback, ms);
  },
  clearTimer(handle: unknown): void {
    clearTimeout(handle);
  },
  random(): number {
    return Math.random();
  },
};

let clientKeyCounter = 0;

const KEY_ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789";

function sanitizeKeyPiece(value: string, maxLength: number): string {
  let out = "";
  for (let i = 0; i < value.length && out.length < maxLength; i += 1) {
    const ch = value.charAt(i);
    const code = value.charCodeAt(i);
    const allowed =
      (code >= 48 && code <= 57) ||
      (code >= 65 && code <= 90) ||
      (code >= 97 && code <= 122) ||
      ch === "." ||
      ch === "_" ||
      ch === "-";
    out += allowed ? ch : "-";
  }
  return out;
}

export function newClientKey(prefix?: string, clock: Clock = defaultClock): string {
  clientKeyCounter += 1;
  let randomPart = "";
  for (let i = 0; i < 16; i += 1) {
    let r = clock.random();
    if (!(r >= 0 && r < 1)) {
      r = 0;
    }
    const index = Math.floor(r * KEY_ALPHABET.length);
    randomPart += KEY_ALPHABET.charAt(index >= KEY_ALPHABET.length ? 0 : index);
  }
  const wall = Math.floor(clock.wallNowMs());
  const safeWall = wall >= 0 ? wall : 0;
  const suffix = safeWall.toString(36) + "-" + clientKeyCounter.toString(36) + "-" + randomPart;
  const rawPrefix = prefix === undefined || prefix === "" ? "key" : prefix;
  const maxPrefixLength = 128 - suffix.length - 1;
  const cleaned = sanitizeKeyPiece(rawPrefix, maxPrefixLength > 0 ? maxPrefixLength : 1);
  const prefixOut = cleaned === "" ? "k" : cleaned;
  if (suffix.length >= 127) {
    return suffix.substring(0, 128);
  }
  return prefixOut + "-" + suffix;
}
