import type { CancelSignal } from "./clock.js";
import type { HttpTransport, WebSocketTransport } from "./transports.js";
export interface FetchHeadersLike {
    forEach(callback: (value: string, name: string) => void): void;
}
export interface FetchResponseLike {
    readonly status: number;
    readonly headers: FetchHeadersLike;
    text(): Promise<string>;
}
export interface AbortSignalLike {
    readonly aborted: boolean;
    readonly reason?: unknown;
    addEventListener?: (type: "abort", listener: () => void, options?: {
        readonly once?: boolean;
    }) => void;
    removeEventListener?: (type: "abort", listener: () => void) => void;
}
export interface AbortControllerLike {
    readonly signal: AbortSignalLike;
    abort(reason?: unknown): void;
}
export interface FetchInitLike {
    readonly method: string;
    readonly headers: Record<string, string>;
    readonly body: string | undefined;
    readonly credentials: "omit";
    readonly cache: "no-store";
    readonly redirect: "error";
    readonly mode: "cors";
    readonly signal?: AbortSignalLike | undefined;
}
export type FetchLike = (url: string, init: FetchInitLike) => Promise<FetchResponseLike>;
export interface FetchHttpTransportOptions {
    readonly fetch?: FetchLike | undefined;
    readonly defaultHeaders?: Record<string, string> | undefined;
    readonly timeoutMs?: number | undefined;
}
export interface BrowserWebSocketMessageEventLike {
    readonly data: unknown;
}
export interface BrowserWebSocketCloseEventLike {
    readonly code?: number | undefined;
    readonly reason?: string | undefined;
}
export interface BrowserWebSocketLike {
    onopen: (() => void) | null;
    onmessage: ((event: BrowserWebSocketMessageEventLike) => void) | null;
    onerror: ((event?: unknown) => void) | null;
    onclose: ((event: BrowserWebSocketCloseEventLike) => void) | null;
    send(data: string): void;
    close(code?: number, reason?: string): void;
}
export interface BrowserWebSocketConstructor {
    new (url: string): BrowserWebSocketLike;
}
export interface BrowserWebSocketTransportOptions {
    readonly WebSocket?: BrowserWebSocketConstructor | undefined;
}
export declare function createFetchHttpTransport(opts?: FetchHttpTransportOptions): HttpTransport;
export declare function createBrowserWebSocketTransport(opts?: BrowserWebSocketTransportOptions): WebSocketTransport;
export declare function fromAbortSignal(abortSignal: AbortSignalLike): CancelSignal;
export declare function createCryptoClientKey(prefix?: string): string;
