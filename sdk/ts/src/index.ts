export const SCHEMA_VERSION = 5;

export {
  SdkError,
  MessagingError,
  ProtocolError,
  TransportError,
  WebSocketClosedError,
  SyncGapError,
  CursorAheadError,
  ReentrancyError,
  TokenShapeError,
  TokenUnavailableError,
  StaleTokenError,
  AuthRejectedError,
  DisposedError,
  ValidationError,
  isMessagingError,
  isProtocolError,
  isTransportError,
  isWebSocketClosedError,
  isSyncGapError,
  isCursorAheadError,
  isReentrancyError,
  isTokenShapeError,
  isTokenUnavailableError,
  isStaleTokenError,
  isAuthRejectedError,
  isDisposedError,
  isValidationError,
} from "./errors.js";
export type {
  ProtocolErrorCode,
  TransportErrorKind,
  WebSocketClosedOptions,
} from "./errors.js";

export type {
  CancelSignal,
  CancelSource,
  Clock,
} from "./clock.js";
export {
  createCancelSource,
  defaultClock,
  newClientKey,
} from "./clock.js";

export {
  utf8ByteLength,
  isValidMessageText,
  parseStrictJson,
  encodePathSegment,
  encodeQueryValue,
  decodeBase64Url,
} from "./encoding.js";

export {
  parseRfc3339Micros,
  compareTimestamps,
  isWithinWindowMicros,
} from "./timestamp.js";
export type { ParsedTimestamp } from "./timestamp.js";

export {
  validateMetadata,
  validateMetadataRawJson,
  canonicalizeMetadata,
} from "./metadata.js";
export type { MetadataValidationResult } from "./metadata.js";

export {
  decodeUntrustedJwtClaims,
} from "./jwt.js";
export type {
  UntrustedJwtClaims,
  UntrustedJwtHeader,
  UntrustedJwtPayload,
} from "./jwt.js";

export type {
  HttpRequest,
  HttpResponse,
  HttpTransport,
  WsCloseEvent,
  WsHandlers,
  WebSocketHandle,
  WebSocketTransport,
  StringStorage,
  CursorStore,
} from "./transports.js";
export {
  MemoryCursorStore,
  WebStorageCursorStore,
  cursorStorageKey,
} from "./transports.js";

export type {
  PrincipalKind,
  Principal,
  PrincipalString,
  MemberRole,
  MemberSeed,
  MemberRoleInput,
  ConversationKind,
  Visibility,
  Admission,
  ConversationInput,
  ProvisionResponse,
  PublicConversation,
  NormalMessage,
  TombstoneMessage,
  Message,
  SendInput,
  HistoryResponse,
  ReadState,
  InboxConversation,
  InboxPage,
  Member,
  MemberPage,
  InvitationStatus,
  Invitation,
  PendingInvitation,
  AcceptedInvitation,
  InvitationInput,
  HintV1,
  HintEventType,
  DiscoverPage,
  InvitationPage,
  ListConversationsParams,
  DiscoverConversationsParams,
  PageParams,
  HistoryParams,
  RequestOptions,
  WsCloseClassification,
} from "./types.js";

export {
  TokenManager,
} from "./token_manager.js";
export type {
  TokenManagerOptions,
  TokenProvider,
  TokenProviderContext,
  TokenProviderResult,
  GetTokenOptions,
} from "./token_manager.js";

export {
  MessagingClient,
} from "./client.js";
export type {
  MessagingClientOptions,
  TokenSource,
} from "./client.js";

export {
  RoomSyncer,
  classifyWsClose,
} from "./room_syncer.js";
export type {
  RoomSyncerOptions,
  RoomSyncerErrorInfo,
  WaitOptions,
} from "./room_syncer.js";

export {
  ReadSeqSyncer,
} from "./read_seq_syncer.js";
export type {
  ReadSeqSyncerOptions,
  ReadSeqErrorInfo,
} from "./read_seq_syncer.js";

export {
  MessagingSession,
} from "./session.js";
export type {
  MessagingSessionOptions,
  SessionDisposeOptions,
  SessionRoomSyncerOptions,
  SessionReadSeqSyncerOptions,
} from "./session.js";
