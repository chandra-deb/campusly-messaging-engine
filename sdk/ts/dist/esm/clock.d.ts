export interface CancelSignal {
    readonly cancelled: boolean;
    readonly reason?: unknown;
    onCancel(listener: () => void): () => void;
}
export interface CancelSource {
    readonly signal: CancelSignal;
    cancel(reason?: unknown): void;
}
export declare function createCancelSource(): CancelSource;
export interface Clock {
    monotonicMs(): number;
    wallNowMs(): number;
    setTimer(callback: () => void, ms: number): unknown;
    clearTimer(handle: unknown): void;
    random(): number;
}
export declare const defaultClock: Clock;
export declare function newClientKey(prefix?: string, clock?: Clock): string;
