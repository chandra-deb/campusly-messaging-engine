import type { Clock } from "./clock.js";
import { MessagingClient } from "./client.js";
import { ReadSeqSyncer } from "./read_seq_syncer.js";
import type { ReadSeqSyncerOptions } from "./read_seq_syncer.js";
import { RoomSyncer } from "./room_syncer.js";
import type { RoomSyncerOptions } from "./room_syncer.js";
import { TokenManager } from "./token_manager.js";
import type { TokenManagerOptions, TokenProvider } from "./token_manager.js";
import type { CursorStore, HttpTransport, WebSocketTransport } from "./transports.js";
export interface MessagingSessionOptions {
    readonly baseUrl?: string | undefined;
    readonly wsUrl?: string | undefined;
    readonly http?: HttpTransport | undefined;
    readonly ws?: WebSocketTransport | undefined;
    readonly tokens?: TokenManager | undefined;
    readonly tokenProvider?: TokenProvider | undefined;
    readonly tokenOptions?: Omit<TokenManagerOptions, "provider"> | undefined;
    readonly client?: MessagingClient | undefined;
    readonly scope?: string | undefined;
    readonly cursorScope?: string | undefined;
    readonly cursorStore?: CursorStore | undefined;
    readonly clock?: Clock | undefined;
    readonly validateMetadata?: boolean | undefined;
}
export interface SessionDisposeOptions {
    readonly forgetCursors?: boolean | undefined;
}
export type SessionRoomSyncerOptions = Omit<RoomSyncerOptions, "client" | "ws" | "wsUrl" | "conversationId" | "tokens" | "cursorStore" | "cursorScope" | "clock">;
export type SessionReadSeqSyncerOptions = Omit<ReadSeqSyncerOptions, "client" | "conversationId" | "clock">;
export declare class MessagingSession {
    readonly tokens: TokenManager;
    readonly client: MessagingClient;
    private readonly wsTransport;
    private readonly wsUrl;
    private readonly clock;
    private readonly scope;
    private readonly cursorStore;
    private disposedFlag;
    private epoch;
    private readonly roomSyncers;
    private readonly readSyncers;
    private readonly trackedCursorKeys;
    constructor(options: MessagingSessionOptions);
    get disposed(): boolean;
    createRoomSyncer(conversationId: string, options?: SessionRoomSyncerOptions): RoomSyncer;
    createReadSeqSyncer(conversationId: string, options?: SessionReadSeqSyncerOptions): ReadSeqSyncer;
    dispose(options?: SessionDisposeOptions): Promise<void>;
}
