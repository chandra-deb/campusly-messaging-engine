import type { CancelSignal } from "./clock.js";
import { encodePathSegment, encodeQueryValue, hasLoneSurrogate, parseJsonWithCode } from "./encoding.js";
import { MessagingError, ProtocolError, TransportError, ValidationError } from "./errors.js";
import { validateMetadata } from "./metadata.js";
import { isTokenManager } from "./token_manager.js";
import type { TokenManager } from "./token_manager.js";
import { parseRfc3339Micros } from "./timestamp.js";
import type {
  AcceptedInvitation,
  Admission,
  ConversationInput,
  ConversationKind,
  DiscoverConversationsParams,
  DiscoverPage,
  HistoryParams,
  HistoryResponse,
  InboxConversation,
  InboxPage,
  Invitation,
  InvitationInput,
  InvitationPage,
  InvitationStatus,
  ListConversationsParams,
  Member,
  MemberPage,
  MemberRoleInput,
  MemberSeed,
  Message,
  PageParams,
  PendingInvitation,
  Principal,
  ProvisionResponse,
  PublicConversation,
  ReadState,
  RequestOptions,
  SendInput,
} from "./types.js";
import type { HttpRequest, HttpResponse, HttpTransport } from "./transports.js";

export type TokenSource = TokenManager | (() => string | Promise<string>);

export interface MessagingClientOptions {
  readonly baseUrl: string;
  readonly http: HttpTransport;
  readonly tokens: TokenSource;
  readonly validateMetadata?: boolean | undefined;
}

const MAX_INT64_STRING = "9223372036854775807";

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function badResponse(message: string): never {
  throw new ProtocolError("invalid_response", message);
}

function badTimestamp(message: string): never {
  throw new ProtocolError("invalid_timestamp", message);
}

function expectRecord(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) {
    badResponse(label + " must be a JSON object");
  }
  return value;
}

function expectString(record: Record<string, unknown>, field: string, label: string): string {
  const value = record[field];
  if (typeof value !== "string") {
    badResponse(label + "." + field + " must be a string");
  }
  return value;
}

function expectOptionalString(
  record: Record<string, unknown>,
  field: string,
  label: string,
): string | undefined {
  const value = record[field];
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "string") {
    badResponse(label + "." + field + " must be a string");
  }
  return value;
}

function expectInt(
  record: Record<string, unknown>,
  field: string,
  label: string,
  minimum: number,
): number {
  const value = record[field];
  if (typeof value !== "number") {
    badResponse(label + "." + field + " must be an integer");
  }
  if (!Number.isFinite(value)) {
    badResponse(label + "." + field + " must be an integer");
  }
  if (!Number.isSafeInteger(value)) {
    throw new ProtocolError("unsafe_integer", label + "." + field + " must be a safe integer");
  }
  if (value < minimum) {
    badResponse(label + "." + field + " is below its minimum");
  }
  return value;
}

function expectOptionalInt(
  record: Record<string, unknown>,
  field: string,
  label: string,
  minimum: number,
): number | undefined {
  const value = record[field];
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "number") {
    badResponse(label + "." + field + " must be an integer");
  }
  if (!Number.isFinite(value)) {
    badResponse(label + "." + field + " must be an integer");
  }
  if (!Number.isSafeInteger(value)) {
    throw new ProtocolError("unsafe_integer", label + "." + field + " must be a safe integer");
  }
  if (value < minimum) {
    badResponse(label + "." + field + " is below its minimum");
  }
  return value;
}

function expectTimestamp(record: Record<string, unknown>, field: string, label: string): string {
  const value = expectString(record, field, label);
  if (parseRfc3339Micros(value) === null) {
    badTimestamp(label + "." + field + " must be a UTC microsecond RFC 3339 timestamp");
  }
  return value;
}

function expectOptionalTimestamp(
  record: Record<string, unknown>,
  field: string,
  label: string,
): string | undefined {
  const value = expectOptionalString(record, field, label);
  if (value === undefined) {
    return undefined;
  }
  if (parseRfc3339Micros(value) === null) {
    badTimestamp(label + "." + field + " must be a UTC microsecond RFC 3339 timestamp");
  }
  return value;
}

function validateMessageValue(value: unknown, label: string): Message {
  const record = expectRecord(value, label);
  expectString(record, "id", label);
  expectInt(record, "seq", label, 1);
  expectString(record, "sender", label);
  expectTimestamp(record, "created_at", label);
  const redactedAt = expectOptionalTimestamp(record, "redacted_at", label);
  if (redactedAt !== undefined) {
    return record as unknown as Message;
  }
  expectString(record, "text", label);
  expectOptionalInt(record, "reply_to_seq", label, 1);
  const mentions = record.mentions;
  if (mentions !== undefined) {
    if (!Array.isArray(mentions)) {
      badResponse(label + ".mentions must be an array");
    }
    for (let i = 0; i < mentions.length; i += 1) {
      if (typeof mentions[i] !== "string") {
        badResponse(label + ".mentions must contain strings");
      }
    }
  }
  const metadata = record.metadata;
  if (metadata !== undefined && !isRecord(metadata)) {
    badResponse(label + ".metadata must be an object");
  }
  return record as unknown as Message;
}

function validateMessageList(value: unknown, label: string): Message[] {
  if (!Array.isArray(value)) {
    badResponse(label + " must be an array");
  }
  const out: Message[] = [];
  for (let i = 0; i < value.length; i += 1) {
    out.push(validateMessageValue(value[i], label + "[" + i + "]"));
  }
  return out;
}

function validateHistoryResponse(value: unknown): HistoryResponse {
  const record = expectRecord(value, "history response");
  const messages = validateMessageList(record.messages, "history response.messages");
  expectInt(record, "last_seq", "history response", 0);
  return record as unknown as HistoryResponse;
}

function validateReadState(value: unknown): ReadState {
  const record = expectRecord(value, "read state");
  expectInt(record, "read_seq", "read state", 0);
  expectInt(record, "last_seq", "read state", 0);
  expectInt(record, "unread_count", "read state", 0);
  return record as unknown as ReadState;
}

function isConversationKind(value: unknown): value is ConversationKind {
  return value === "direct" || value === "group";
}

function isAdmission(value: unknown): value is Admission {
  return value === "open" || value === "managed";
}

function isInvitationStatus(value: unknown): value is InvitationStatus {
  return (
    value === "pending" ||
    value === "accepted" ||
    value === "declined" ||
    value === "revoked" ||
    value === "expired" ||
    value === "superseded"
  );
}

function validateInboxConversation(value: unknown, label: string): InboxConversation {
  const record = expectRecord(value, label);
  expectString(record, "id", label);
  if (!isConversationKind(record.kind)) {
    badResponse(label + ".kind is invalid");
  }
  if (record.visibility !== "private" && record.visibility !== "public") {
    badResponse(label + ".visibility is invalid");
  }
  if (!isAdmission(record.admission)) {
    badResponse(label + ".admission is invalid");
  }
  expectTimestamp(record, "created_at", label);
  expectTimestamp(record, "last_activity_at", label);
  if (record.role !== "member" && record.role !== "manager") {
    badResponse(label + ".role is invalid");
  }
  expectInt(record, "last_seq", label, 0);
  expectInt(record, "read_seq", label, 0);
  expectInt(record, "unread_count", label, 0);
  expectOptionalString(record, "peer", label);
  if (record.last_message !== undefined) {
    validateMessageValue(record.last_message, label + ".last_message");
  }
  return record as unknown as InboxConversation;
}

function validateInboxPage(value: unknown): InboxPage {
  const record = expectRecord(value, "inbox page");
  if (!Array.isArray(record.conversations)) {
    badResponse("inbox page.conversations must be an array");
  }
  const conversations: InboxConversation[] = [];
  for (let i = 0; i < record.conversations.length; i += 1) {
    conversations.push(validateInboxConversation(record.conversations[i], "inbox page.conversations[" + i + "]"));
  }
  expectOptionalString(record, "next_cursor", "inbox page");
  return record as unknown as InboxPage;
}

function validatePublicConversation(value: unknown, label: string): PublicConversation {
  const record = expectRecord(value, label);
  expectString(record, "id", label);
  if (record.kind !== "group") {
    badResponse(label + ".kind is invalid");
  }
  if (record.visibility !== "public") {
    badResponse(label + ".visibility is invalid");
  }
  if (!isAdmission(record.admission)) {
    badResponse(label + ".admission is invalid");
  }
  expectTimestamp(record, "created_at", label);
  return record as unknown as PublicConversation;
}

function validateDiscoverPage(value: unknown): DiscoverPage {
  const record = expectRecord(value, "discover page");
  if (!Array.isArray(record.conversations)) {
    badResponse("discover page.conversations must be an array");
  }
  const conversations: PublicConversation[] = [];
  for (let i = 0; i < record.conversations.length; i += 1) {
    conversations.push(validatePublicConversation(record.conversations[i], "discover page.conversations[" + i + "]"));
  }
  expectOptionalString(record, "next_cursor", "discover page");
  return record as unknown as DiscoverPage;
}

function validateMember(value: unknown, label: string): Member {
  const record = expectRecord(value, label);
  expectString(record, "principal", label);
  if (record.role !== "member" && record.role !== "manager") {
    badResponse(label + ".role is invalid");
  }
  expectTimestamp(record, "joined_at", label);
  return record as unknown as Member;
}

function validateMemberPage(value: unknown): MemberPage {
  const record = expectRecord(value, "member page");
  if (!Array.isArray(record.members)) {
    badResponse("member page.members must be an array");
  }
  const members: Member[] = [];
  for (let i = 0; i < record.members.length; i += 1) {
    members.push(validateMember(record.members[i], "member page.members[" + i + "]"));
  }
  expectOptionalString(record, "next_cursor", "member page");
  return record as unknown as MemberPage;
}

function validateInvitation(value: unknown, label: string): Invitation {
  const record = expectRecord(value, label);
  expectString(record, "id", label);
  expectString(record, "conversation_id", label);
  expectString(record, "inviter", label);
  expectString(record, "invitee", label);
  if (!isInvitationStatus(record.status)) {
    badResponse(label + ".status is invalid");
  }
  expectTimestamp(record, "created_at", label);
  expectTimestamp(record, "expires_at", label);
  const resolvedAt = expectOptionalTimestamp(record, "resolved_at", label);
  if (record.status === "pending" && resolvedAt !== undefined) {
    badResponse(label + ".resolved_at must be omitted while pending");
  }
  if (record.status !== "pending" && resolvedAt === undefined) {
    badResponse(label + ".resolved_at is required once resolved");
  }
  return record as unknown as Invitation;
}

function validateInvitationPage(value: unknown): InvitationPage {
  const record = expectRecord(value, "invitation page");
  if (!Array.isArray(record.invitations)) {
    badResponse("invitation page.invitations must be an array");
  }
  const invitations: PendingInvitation[] = [];
  for (let i = 0; i < record.invitations.length; i += 1) {
    const invitation = validateInvitation(record.invitations[i], "invitation page.invitations[" + i + "]");
    if (invitation.status !== "pending") {
      badResponse("invitation page.invitations must contain pending invitations");
    }
    invitations.push(invitation as PendingInvitation);
  }
  expectOptionalString(record, "next_cursor", "invitation page");
  return record as unknown as InvitationPage;
}

function extractErrorCode(body: string): string {
  try {
    const parsed = parseJsonWithCode(body, "invalid_response");
    if (isRecord(parsed)) {
      const code = parsed.error;
      if (typeof code === "string" && code.length > 0) {
        return code;
      }
    }
  } catch {
    // Non-JSON or malformed error bodies collapse to http_error.
  }
  return "http_error";
}

function validatePathSegment(value: string, label: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw new ValidationError(label + " must be a non-empty string");
  }
  if (value === "." || value === "..") {
    throw new ValidationError(label + " must not be \".\" or \"..\"");
  }
  if (hasLoneSurrogate(value)) {
    throw new ValidationError(label + " contains a lone UTF-16 surrogate");
  }
  try {
    return encodePathSegment(value);
  } catch {
    throw new ValidationError(label + " could not be percent-encoded");
  }
}

function formatRedactionSeq(value: unknown): string {
  let candidate: unknown = value;
  if (isRecord(candidate) && "seq" in candidate) {
    candidate = candidate.seq;
  }
  if (typeof candidate === "number") {
    if (!Number.isSafeInteger(candidate) || candidate < 1) {
      throw new ValidationError("seq must be a positive safe integer");
    }
    return String(candidate);
  }
  if (typeof candidate === "string") {
    if (candidate.length === 0) {
      throw new ValidationError("seq must be a positive base-10 integer");
    }
    if (candidate.charAt(0) === "0") {
      throw new ValidationError("seq must not have leading zeros");
    }
    for (let i = 0; i < candidate.length; i += 1) {
      const code = candidate.charCodeAt(i);
      if (code < 48 || code > 57) {
        throw new ValidationError("seq must be a positive base-10 integer");
      }
    }
    if (candidate.length > MAX_INT64_STRING.length) {
      throw new ValidationError("seq exceeds int64 range");
    }
    if (candidate.length === MAX_INT64_STRING.length && candidate > MAX_INT64_STRING) {
      throw new ValidationError("seq exceeds int64 range");
    }
    return candidate;
  }
  throw new ValidationError("seq must be a positive integer");
}

function jsonBody(value: unknown): string {
  try {
    const encoded = JSON.stringify(value);
    if (typeof encoded !== "string") {
      throw new ValidationError("request body is not JSON-serializable");
    }
    return encoded;
  } catch (error) {
    if (error instanceof ValidationError) {
      throw error;
    }
    throw new ValidationError("request body is not JSON-serializable");
  }
}

export class MessagingClient {
  readonly baseUrl: string;
  readonly tokens: TokenSource;
  private readonly http: HttpTransport;
  private readonly validateMetadataEnabled: boolean;

  constructor(options: MessagingClientOptions) {
    if (options === null || typeof options !== "object") {
      throw new ValidationError("MessagingClient requires options");
    }
    if (typeof options.baseUrl !== "string" || options.baseUrl.length === 0) {
      throw new ValidationError("baseUrl must be a non-empty string");
    }
    if (options.http === null || typeof options.http !== "object" || typeof options.http.request !== "function") {
      throw new ValidationError("http transport with request() is required");
    }
    if (
      options.tokens === null ||
      (typeof options.tokens !== "function" && !isTokenManager(options.tokens))
    ) {
      throw new ValidationError("tokens must be a TokenManager or token provider function");
    }
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.http = options.http;
    this.tokens = options.tokens;
    this.validateMetadataEnabled = options.validateMetadata !== false;
  }

  private async acquireToken(signal: CancelSignal | undefined, forceRefresh?: boolean, reason?: string): Promise<string> {
    if (signal !== undefined && signal.cancelled) {
      throw new TransportError("cancelled");
    }
    const source = this.tokens;
    if (isTokenManager(source)) {
      const options: { forceRefresh?: boolean; reason?: string; signal?: CancelSignal } = {};
      if (forceRefresh === true) {
        options.forceRefresh = true;
      }
      if (reason !== undefined) {
        options.reason = reason;
      }
      if (signal !== undefined) {
        options.signal = signal;
      }
      return source.getToken(options);
    }
    const provider = source as () => string | Promise<string>;
    const token = await provider();
    if (typeof token !== "string" || token.length === 0) {
      throw new ValidationError("token provider returned an invalid token");
    }
    return token;
  }

  private urlFor(path: string, query: Array<[string, string | number | undefined]>): string {
    let url = this.baseUrl + path;
    let first = true;
    for (let i = 0; i < query.length; i += 1) {
      const entry = query[i];
      if (entry === undefined) {
        continue;
      }
      const key = entry[0];
      const value = entry[1];
      if (value === undefined) {
        continue;
      }
      const encodedKey = encodeQueryValue(key);
      const encodedValue = encodeQueryValue(typeof value === "number" ? String(value) : value);
      if (first) {
        url += "?";
        first = false;
      } else {
        url += "&";
      }
      url += encodedKey + "=" + encodedValue;
    }
    return url;
  }

  private async sendOnce(
    method: string,
    url: string,
    body: string | null,
    signal: CancelSignal | undefined,
    token: string,
  ): Promise<HttpResponse> {
    if (signal !== undefined && signal.cancelled) {
      throw new TransportError("cancelled");
    }
    const headers: Record<string, string> = {
      Authorization: "Bearer " + token,
    };
    if (body !== null) {
      headers["Content-Type"] = "application/json";
    }
    const req: HttpRequest = {
      method,
      url,
      headers,
      body,
    };
    if (signal !== undefined) {
      (req as { signal?: CancelSignal }).signal = signal;
    }
    return this.http.request(req);
  }

  private async execute(
    method: string,
    path: string,
    query: Array<[string, string | number | undefined]>,
    body: string | null,
    options: RequestOptions | undefined,
  ): Promise<HttpResponse | null> {
    const signal = options === undefined ? undefined : options.signal;
    const url = this.urlFor(path, query);
    const firstToken = await this.acquireToken(signal, false, "http");
    let response = await this.sendOnce(method, url, body, signal, firstToken);
    if (response.status === 401) {
      const firstCode = extractErrorCode(response.body);
      const source = this.tokens;
      if (firstCode === "invalid_credential" && isTokenManager(source)) {
        if (signal !== undefined && signal.cancelled) {
          throw new TransportError("cancelled");
        }
        source.invalidate(firstToken);
        const refreshOpts: {
          forceRefresh: boolean;
          reason: string;
          minValidityMs: number;
          signal?: CancelSignal;
        } = {
          forceRefresh: true,
          reason: "rejected",
          minValidityMs: 0,
        };
        if (signal !== undefined) {
          refreshOpts.signal = signal;
        }
        const refreshed = await source.getToken(refreshOpts);
        if (refreshed !== firstToken) {
          response = await this.sendOnce(method, url, body, signal, refreshed);
        }
      }
    }
    if (response.status >= 200 && response.status < 300) {
      return response;
    }
    const code = extractErrorCode(response.body);
    throw new MessagingError(response.status, code);
  }

  private parseBody(response: HttpResponse): unknown {
    if (typeof response.body !== "string") {
      badResponse("HTTP response body must be a string");
    }
    return parseJsonWithCode(response.body, "invalid_response");
  }

  private async requestJson(
    method: string,
    path: string,
    query: Array<[string, string | number | undefined]>,
    body: string | null,
    options: RequestOptions | undefined,
  ): Promise<unknown> {
    const response = await this.execute(method, path, query, body, options);
    if (response === null) {
      badResponse("missing HTTP response");
    }
    const parsed = this.parseBody(response);
    return parsed;
  }

  private async requestVoid(
    method: string,
    path: string,
    query: Array<[string, string | number | undefined]>,
    body: string | null,
    options: RequestOptions | undefined,
  ): Promise<void> {
    const response = await this.execute(method, path, query, body, options);
    if (response === null) {
      badResponse("missing HTTP response");
    }
    if (response.status === 204 || response.body === "") {
      return;
    }
    // Any successful non-204 response still parses as JSON so malformed
    // server frames cannot pass silently.
    this.parseBody(response);
  }

  private conversationPath(conversationId: string, suffix: string): string {
    return "/v1/conversations/" + validatePathSegment(conversationId, "conversationId") + suffix;
  }

  private invitationPath(inviteId: string, suffix: string): string {
    return "/v1/invitations/" + validatePathSegment(inviteId, "inviteId") + suffix;
  }

  async provisionConversation(input: ConversationInput, options?: RequestOptions): Promise<ProvisionResponse> {
    const body: Record<string, unknown> = {
      kind: input.kind,
      visibility: input.visibility,
      admission: input.admission,
    };
    if (input.client_key !== undefined) {
      body.client_key = input.client_key;
    }
    body.members = input.members;
    return this.requestJson("POST", "/v1/conversations", [], jsonBody(body), options).then((value) => {
      const record = expectRecord(value, "provision response");
      expectString(record, "id", "provision response");
      return record as unknown as ProvisionResponse;
    });
  }

  async listConversations(
    params?: ListConversationsParams,
    options?: RequestOptions,
  ): Promise<InboxPage> {
    const p = params === undefined ? {} : params;
    const query: Array<[string, string | number | undefined]> = [
      ["limit", p.limit],
      ["cursor", p.cursor],
      ["kind", p.kind],
    ];
    return this.requestJson("GET", "/v1/conversations", query, null, options).then(validateInboxPage);
  }

  async discoverConversations(
    params?: DiscoverConversationsParams,
    options?: RequestOptions,
  ): Promise<DiscoverPage> {
    const p = params === undefined ? {} : params;
    const query: Array<[string, string | number | undefined]> = [
      ["limit", p.limit],
      ["cursor", p.cursor],
      ["admission", p.admission],
    ];
    return this.requestJson("GET", "/v1/discover/conversations", query, null, options).then(
      validateDiscoverPage,
    );
  }

  async joinOpenGroup(conversationId: string, options?: RequestOptions): Promise<void> {
    return this.requestVoid("POST", this.conversationPath(conversationId, "/join"), [], null, options);
  }

  async leaveGroup(conversationId: string, options?: RequestOptions): Promise<void> {
    return this.requestVoid("POST", this.conversationPath(conversationId, "/leave"), [], null, options);
  }

  async deleteGroup(conversationId: string, options?: RequestOptions): Promise<void> {
    return this.requestVoid("POST", this.conversationPath(conversationId, "/delete"), [], null, options);
  }

  async listMembers(
    conversationId: string,
    params?: PageParams,
    options?: RequestOptions,
  ): Promise<MemberPage> {
    const p = params === undefined ? {} : params;
    const query: Array<[string, string | number | undefined]> = [
      ["limit", p.limit],
      ["cursor", p.cursor],
    ];
    return this.requestJson(
      "GET",
      this.conversationPath(conversationId, "/members"),
      query,
      null,
      options,
    ).then(validateMemberPage);
  }

  async addMember(conversationId: string, input: MemberSeed, options?: RequestOptions): Promise<void> {
    const body: Record<string, unknown> = { kind: input.kind, sub: input.sub };
    if (input.role !== undefined) {
      body.role = input.role;
    }
    return this.requestVoid(
      "POST",
      this.conversationPath(conversationId, "/members/add"),
      [],
      jsonBody(body),
      options,
    );
  }

  async removeMember(conversationId: string, input: Principal, options?: RequestOptions): Promise<void> {
    const body: Record<string, unknown> = { kind: input.kind, sub: input.sub };
    return this.requestVoid(
      "POST",
      this.conversationPath(conversationId, "/members/remove"),
      [],
      jsonBody(body),
      options,
    );
  }

  async setMemberRole(
    conversationId: string,
    input: MemberRoleInput,
    options?: RequestOptions,
  ): Promise<void> {
    const body: Record<string, unknown> = {
      kind: input.kind,
      sub: input.sub,
      role: input.role,
    };
    return this.requestVoid(
      "POST",
      this.conversationPath(conversationId, "/members/role"),
      [],
      jsonBody(body),
      options,
    );
  }

  async markRead(conversationId: string, seq: number | { readonly seq: number }, options?: RequestOptions): Promise<ReadState> {
    let seqValue: unknown = seq;
    if (isRecord(seqValue) && "seq" in seqValue) {
      seqValue = seqValue.seq;
    }
    const body = jsonBody({ seq: seqValue });
    return this.requestJson(
      "POST",
      this.conversationPath(conversationId, "/read"),
      [],
      body,
      options,
    ).then(validateReadState);
  }

  async sendMessage(conversationId: string, input: SendInput, options?: RequestOptions): Promise<Message> {
    if (input.metadata !== undefined && this.validateMetadataEnabled) {
      const validation = validateMetadata(input.metadata);
      if (!validation.ok) {
        throw new ValidationError(validation.reason);
      }
    }
    const body: Record<string, unknown> = {
      client_key: input.client_key,
      text: input.text,
    };
    if (input.reply_to_seq !== undefined) {
      body.reply_to_seq = input.reply_to_seq;
    }
    if (input.mentions !== undefined) {
      body.mentions = input.mentions;
    }
    if (input.metadata !== undefined) {
      body.metadata = input.metadata;
    }
    return this.requestJson(
      "POST",
      this.conversationPath(conversationId, "/messages"),
      [],
      jsonBody(body),
      options,
    ).then((value) => validateMessageValue(value, "send response"));
  }

  async getHistory(
    conversationId: string,
    params?: HistoryParams,
    options?: RequestOptions,
  ): Promise<HistoryResponse> {
    const p = params === undefined ? {} : params;
    const query: Array<[string, string | number | undefined]> = [
      ["limit", p.limit],
      ["after", p.after],
      ["before", p.before],
    ];
    return this.requestJson(
      "GET",
      this.conversationPath(conversationId, "/messages"),
      query,
      null,
      options,
    ).then(validateHistoryResponse);
  }

  async getHistoryMessages(
    conversationId: string,
    params?: HistoryParams,
    options?: RequestOptions,
  ): Promise<Message[]> {
    return this.getHistory(conversationId, params, options).then((response) => response.messages);
  }

  async redactMessage(
    conversationId: string,
    seq: number | string | { readonly seq: number | string },
    options?: RequestOptions,
  ): Promise<Message> {
    const seqPath = formatRedactionSeq(seq);
    return this.requestJson(
      "POST",
      this.conversationPath(conversationId, "/messages/" + seqPath + "/redact"),
      [],
      null,
      options,
    ).then((value) => validateMessageValue(value, "redact response"));
  }

  async createInvitation(
    conversationId: string,
    input: InvitationInput,
    options?: RequestOptions,
  ): Promise<PendingInvitation> {
    const body: Record<string, unknown> = { kind: input.kind, sub: input.sub };
    if (input.ttl_seconds !== undefined) {
      body.ttl_seconds = input.ttl_seconds;
    }
    return this.requestJson(
      "POST",
      this.conversationPath(conversationId, "/invitations"),
      [],
      jsonBody(body),
      options,
    ).then((value) => {
      const invitation = validateInvitation(value, "invitation response");
      return invitation as PendingInvitation;
    });
  }

  async listRoomInvitations(
    conversationId: string,
    params?: PageParams,
    options?: RequestOptions,
  ): Promise<InvitationPage> {
    const p = params === undefined ? {} : params;
    const query: Array<[string, string | number | undefined]> = [
      ["limit", p.limit],
      ["cursor", p.cursor],
    ];
    return this.requestJson(
      "GET",
      this.conversationPath(conversationId, "/invitations"),
      query,
      null,
      options,
    ).then(validateInvitationPage);
  }

  async revokeInvitation(
    conversationId: string,
    inviteId: string,
    options?: RequestOptions,
  ): Promise<void> {
    return this.requestVoid(
      "POST",
      this.conversationPath(
        conversationId,
        "/invitations/" + validatePathSegment(inviteId, "inviteId") + "/revoke",
      ),
      [],
      null,
      options,
    );
  }

  async listIncomingInvitations(params?: PageParams, options?: RequestOptions): Promise<InvitationPage> {
    const p = params === undefined ? {} : params;
    const query: Array<[string, string | number | undefined]> = [
      ["limit", p.limit],
      ["cursor", p.cursor],
    ];
    return this.requestJson("GET", "/v1/invitations", query, null, options).then(
      validateInvitationPage,
    );
  }

  async acceptInvitation(inviteId: string, options?: RequestOptions): Promise<AcceptedInvitation> {
    return this.requestJson(
      "POST",
      this.invitationPath(inviteId, "/accept"),
      [],
      null,
      options,
    ).then((value) => {
      const invitation = validateInvitation(value, "accepted invitation response");
      if (invitation.status !== "accepted") {
        badResponse("accepted invitation response.status must be accepted");
      }
      return invitation as AcceptedInvitation;
    });
  }

  async declineInvitation(inviteId: string, options?: RequestOptions): Promise<void> {
    return this.requestVoid("POST", this.invitationPath(inviteId, "/decline"), [], null, options);
  }
}
