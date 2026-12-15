import type { Clock } from "./clock.js";
import { defaultClock } from "./clock.js";
import { MessagingClient } from "./client.js";
import { DisposedError, ValidationError } from "./errors.js";
import { ReadSeqSyncer } from "./read_seq_syncer.js";
import type { ReadSeqSyncerOptions } from "./read_seq_syncer.js";
import { RoomSyncer } from "./room_syncer.js";
import type { RoomSyncerOptions } from "./room_syncer.js";
import { TokenManager } from "./token_manager.js";
import type { TokenManagerOptions, TokenProvider } from "./token_manager.js";
import type {
  CursorStore,
  HttpTransport,
  WebSocketTransport,
} from "./transports.js";
import { cursorStorageKey } from "./transports.js";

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

export type SessionRoomSyncerOptions = Omit<
  RoomSyncerOptions,
  | "client"
  | "ws"
  | "wsUrl"
  | "conversationId"
  | "tokens"
  | "cursorStore"
  | "cursorScope"
  | "clock"
>;

export type SessionReadSeqSyncerOptions = Omit<
  ReadSeqSyncerOptions,
  "client" | "conversationId" | "clock"
>;

interface TrackedCursorKey {
  readonly store: CursorStore;
  readonly key: string;
}

export class MessagingSession {
  readonly tokens: TokenManager;
  readonly client: MessagingClient;
  private readonly wsTransport: WebSocketTransport | undefined;
  private readonly wsUrl: string | undefined;
  private readonly clock: Clock;
  private readonly scope: string;
  private readonly cursorStore: CursorStore | undefined;
  private disposedFlag: boolean;
  private epoch: number;
  private readonly roomSyncers: RoomSyncer[];
  private readonly readSyncers: ReadSeqSyncer[];
  private readonly trackedCursorKeys: TrackedCursorKey[];

  constructor(options: MessagingSessionOptions) {
    if (options === null || typeof options !== "object") {
      throw new ValidationError("MessagingSession requires options");
    }
    let tokens: TokenManager;
    if (options.tokens !== undefined) {
      tokens = options.tokens;
    } else if (options.tokenProvider !== undefined) {
      const tokenOptions: TokenManagerOptions = Object.assign(
        {},
        options.tokenOptions === undefined ? {} : options.tokenOptions,
        {
          provider: options.tokenProvider,
          clock:
            options.clock !== undefined
              ? options.clock
              : options.tokenOptions === undefined
                ? undefined
                : options.tokenOptions.clock,
        },
      );
      tokens = new TokenManager(tokenOptions);
    } else {
      throw new ValidationError("MessagingSession requires tokens or tokenProvider");
    }
    if (options.client !== undefined) {
      if (typeof options.client !== "object" || options.client === null) {
        throw new ValidationError("client must be a MessagingClient");
      }
    }
    let client: MessagingClient;
    if (options.client !== undefined) {
      client = options.client;
    } else {
      if (typeof options.baseUrl !== "string" || options.baseUrl.length === 0) {
        throw new ValidationError("MessagingSession requires baseUrl when client is not provided");
      }
      if (
        options.http === undefined ||
        options.http === null ||
        typeof options.http.request !== "function"
      ) {
        throw new ValidationError("MessagingSession requires http when client is not provided");
      }
      const clientOptions: {
        baseUrl: string;
        http: HttpTransport;
        tokens: TokenManager;
        validateMetadata?: boolean;
      } = {
        baseUrl: options.baseUrl,
        http: options.http,
        tokens,
      };
      if (options.validateMetadata !== undefined) {
        clientOptions.validateMetadata = options.validateMetadata;
      }
      client = new MessagingClient(clientOptions);
    }
    this.tokens = tokens;
    this.client = client;
    this.wsTransport = options.ws;
    this.wsUrl = options.wsUrl;
    this.clock = options.clock === undefined ? defaultClock : options.clock;
    const scope =
      options.scope !== undefined
        ? options.scope
        : options.cursorScope !== undefined
          ? options.cursorScope
          : "";
    this.scope = scope;
    this.cursorStore = options.cursorStore;
    this.disposedFlag = false;
    this.epoch = 0;
    this.roomSyncers = [];
    this.readSyncers = [];
    this.trackedCursorKeys = [];
  }

  get disposed(): boolean {
    return this.disposedFlag;
  }

  createRoomSyncer(conversationId: string, options?: SessionRoomSyncerOptions): RoomSyncer {
    if (this.disposedFlag) {
      throw new DisposedError("MessagingSession has been disposed");
    }
    const opts = Object.assign(
      {},
      options === undefined ? {} : options,
    ) as unknown as RoomSyncerOptions;
    if (opts.conversationId === undefined) {
      (opts as { conversationId: string }).conversationId = conversationId;
    }
    if (opts.client === undefined) {
      (opts as { client: MessagingClient }).client = this.client;
    }
    if (opts.ws === undefined) {
      if (this.wsTransport === undefined) {
        throw new ValidationError("MessagingSession has no WebSocket transport");
      }
      (opts as { ws: WebSocketTransport }).ws = this.wsTransport;
    }
    if (opts.wsUrl === undefined) {
      if (this.wsUrl === undefined) {
        throw new ValidationError("MessagingSession has no wsUrl");
      }
      (opts as { wsUrl: string }).wsUrl = this.wsUrl;
    }
    if (opts.tokens === undefined && opts.tokenProvider === undefined) {
      (opts as { tokens: TokenManager }).tokens = this.tokens;
    }
    if (opts.clock === undefined) {
      (opts as { clock: Clock }).clock = this.clock;
    }
    if (opts.cursorStore === undefined && this.cursorStore !== undefined) {
      (opts as { cursorStore: CursorStore }).cursorStore = this.cursorStore;
    }
    if (opts.cursorScope === undefined && opts.scope === undefined) {
      (opts as { cursorScope: string }).cursorScope = this.scope;
    }
    const syncer = new RoomSyncer(opts);
    this.roomSyncers.push(syncer);
    if (opts.cursorStore !== undefined) {
      const scope =
        opts.cursorScope !== undefined
          ? opts.cursorScope
          : opts.scope !== undefined
            ? opts.scope
            : this.scope;
      this.trackedCursorKeys.push({
        store: opts.cursorStore,
        key: cursorStorageKey(scope, conversationId),
      });
    }
    return syncer;
  }

  createReadSeqSyncer(
    conversationId: string,
    options?: SessionReadSeqSyncerOptions,
  ): ReadSeqSyncer {
    if (this.disposedFlag) {
      throw new DisposedError("MessagingSession has been disposed");
    }
    const opts = Object.assign(
      {},
      options === undefined ? {} : options,
    ) as unknown as ReadSeqSyncerOptions;
    if (opts.conversationId === undefined) {
      (opts as { conversationId: string }).conversationId = conversationId;
    }
    if (opts.client === undefined) {
      (opts as { client: MessagingClient }).client = this.client;
    }
    if (opts.clock === undefined) {
      (opts as { clock: Clock }).clock = this.clock;
    }
    const syncer = new ReadSeqSyncer(opts);
    this.readSyncers.push(syncer);
    return syncer;
  }

  async dispose(options?: SessionDisposeOptions): Promise<void> {
    if (this.disposedFlag) {
      return;
    }
    this.disposedFlag = true;
    this.epoch += 1;
    for (let i = 0; i < this.roomSyncers.length; i += 1) {
      const syncer = this.roomSyncers[i];
      if (syncer !== undefined) {
        syncer.stop();
      }
    }
    const stopPromises: Array<Promise<void>> = [];
    for (let i = 0; i < this.readSyncers.length; i += 1) {
      const syncer = this.readSyncers[i];
      if (syncer !== undefined) {
        stopPromises.push(
          syncer.stop().then(
            () => undefined,
            () => undefined,
          ),
        );
      }
    }
    await Promise.all(stopPromises);
    this.tokens.dispose();
    if (options !== undefined && options.forgetCursors === true) {
      const removePromises: Array<Promise<void>> = [];
      for (let i = 0; i < this.trackedCursorKeys.length; i += 1) {
        const entry = this.trackedCursorKeys[i];
        if (entry !== undefined) {
          removePromises.push(
            entry.store.remove(entry.key).then(
              () => undefined,
              () => undefined,
            ),
          );
        }
      }
      await Promise.all(removePromises);
    }
  }
}
