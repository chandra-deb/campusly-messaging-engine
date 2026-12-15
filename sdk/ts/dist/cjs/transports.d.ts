import type { CancelSignal } from "./clock.js";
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
export declare function cursorStorageKey(scope: string, conversationId: string): string;
export declare class MemoryCursorStore implements CursorStore {
    private readonly values;
    constructor();
    load(key: string): Promise<number | null>;
    save(key: string, seq: number): Promise<void>;
    remove(key: string): Promise<void>;
}
export declare class WebStorageCursorStore implements CursorStore {
    private readonly storage;
    constructor(storage: StringStorage);
    load(key: string): Promise<number | null>;
    save(key: string, seq: number): Promise<void>;
    remove(key: string): Promise<void>;
}
