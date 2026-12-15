import type { CancelSignal, Clock } from "./clock.js";
export interface TokenProviderContext {
    readonly signal: CancelSignal;
    readonly reason: string;
}
export type TokenProviderResult = string | {
    readonly token: string;
    readonly expiresIn?: number | undefined;
};
export type TokenProvider = (context: TokenProviderContext) => TokenProviderResult | Promise<TokenProviderResult>;
export interface TokenManagerOptions {
    readonly provider: TokenProvider;
    readonly clock?: Clock | undefined;
    readonly expectedSub?: string | undefined;
    readonly expectedApp?: string | undefined;
    readonly expectedIssuer?: string | undefined;
    readonly skewSafetyMs?: number | undefined;
    readonly refreshLeadMs?: number | undefined;
    readonly jitterRatio?: number | undefined;
    readonly minValidityMs?: number | undefined;
    readonly backgroundRetryMinMs?: number | undefined;
    readonly backgroundRetryMaxMs?: number | undefined;
    readonly providerTimeoutMs?: number | undefined;
    readonly onRefreshError?: ((error: unknown) => void) | undefined;
}
export interface GetTokenOptions {
    readonly forceRefresh?: boolean | undefined;
    readonly minValidityMs?: number | undefined;
    readonly reason?: string | undefined;
    readonly signal?: CancelSignal | undefined;
}
export declare function isTokenManager(value: unknown): value is TokenManager;
export declare class TokenManager {
    private readonly provider;
    private readonly clock;
    private readonly expectedSub;
    private readonly expectedApp;
    private readonly expectedIssuer;
    private readonly skewSafetyMs;
    private readonly refreshLeadMs;
    private readonly jitterRatio;
    private readonly defaultMinValidityMs;
    private readonly retryMinMs;
    private readonly retryMaxMs;
    private readonly providerTimeoutMs;
    private readonly onRefreshError;
    private currentToken;
    private currentRecord;
    private disposedFlag;
    private inFlight;
    private timerHandle;
    private timerArmed;
    private rejectedRing;
    private backgroundAttempt;
    private rejectionEpoch;
    private lastRejectedRefreshEpoch;
    private invalidationGen;
    private nextRetryMonoMs;
    private lastRefreshError;
    constructor(options: TokenManagerOptions);
    get disposed(): boolean;
    isRejected(token: string): boolean;
    private rememberRejected;
    invalidate(token: string): boolean;
    private clearTimer;
    private armTimer;
    private scheduleRefreshTimer;
    private nextRetryDelay;
    private scheduleRetryTimer;
    private backgroundRefresh;
    private decodeProviderResult;
    private clearFlightTimer;
    private createFlight;
    private launchProvider;
    private startRefresh;
    private finishFlightSuccess;
    private finishFlightFailure;
    private validCached;
    private wrapFailure;
    private awaitFlightPromise;
    private awaitStaleFlight;
    private executeForceRefresh;
    getToken(options?: GetTokenOptions): Promise<string>;
    private awaitFlightWithFallback;
    dispose(): void;
}
