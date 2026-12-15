import type { CancelSignal } from "./clock.js";
export type PrincipalKind = "human" | "agent" | "service";
export interface Principal {
    readonly kind: PrincipalKind;
    readonly sub: string;
}
export type PrincipalString = string;
export type MemberRole = "member" | "manager";
export interface MemberSeed extends Principal {
    readonly role?: MemberRole | undefined;
}
export interface MemberRoleInput extends Principal {
    readonly role: MemberRole;
}
export type ConversationKind = "direct" | "group";
export type Visibility = "private" | "public";
export type Admission = "open" | "managed";
export interface ConversationInput {
    readonly kind: ConversationKind;
    readonly visibility: Visibility;
    readonly admission: Admission;
    readonly client_key?: string | undefined;
    readonly members: MemberSeed[];
}
export interface ProvisionResponse {
    readonly id: string;
}
export interface PublicConversation {
    readonly id: string;
    readonly kind: "group";
    readonly visibility: "public";
    readonly admission: Admission;
    readonly created_at: string;
}
export interface NormalMessage {
    readonly id: string;
    readonly seq: number;
    readonly sender: PrincipalString;
    readonly created_at: string;
    readonly text: string;
    readonly reply_to_seq?: number | undefined;
    readonly mentions?: PrincipalString[] | undefined;
    readonly metadata?: Record<string, unknown> | undefined;
    readonly redacted_at?: undefined;
}
export interface TombstoneMessage {
    readonly id: string;
    readonly seq: number;
    readonly sender: PrincipalString;
    readonly created_at: string;
    readonly redacted_at: string;
    readonly text?: undefined;
    readonly reply_to_seq?: undefined;
    readonly mentions?: undefined;
    readonly metadata?: undefined;
}
export type Message = NormalMessage | TombstoneMessage;
export interface SendInput {
    readonly client_key: string;
    readonly text: string;
    readonly reply_to_seq?: number | undefined;
    readonly mentions?: Principal[] | undefined;
    readonly metadata?: Record<string, unknown> | undefined;
}
export interface HistoryResponse {
    readonly messages: Message[];
    readonly last_seq: number;
}
export interface ReadState {
    readonly read_seq: number;
    readonly last_seq: number;
    readonly unread_count: number;
}
export interface InboxConversation {
    readonly id: string;
    readonly kind: ConversationKind;
    readonly visibility: Visibility;
    readonly admission: Admission;
    readonly created_at: string;
    readonly last_activity_at: string;
    readonly role: MemberRole;
    readonly last_seq: number;
    readonly read_seq: number;
    readonly unread_count: number;
    readonly peer?: PrincipalString | undefined;
    readonly last_message?: Message | undefined;
}
export interface InboxPage {
    readonly conversations: InboxConversation[];
    readonly next_cursor?: string | undefined;
}
export interface Member {
    readonly principal: PrincipalString;
    readonly role: MemberRole;
    readonly joined_at: string;
}
export interface MemberPage {
    readonly members: Member[];
    readonly next_cursor?: string | undefined;
}
export type InvitationStatus = "pending" | "accepted" | "declined" | "revoked" | "expired" | "superseded";
export interface Invitation {
    readonly id: string;
    readonly conversation_id: string;
    readonly inviter: PrincipalString;
    readonly invitee: PrincipalString;
    readonly status: InvitationStatus;
    readonly created_at: string;
    readonly expires_at: string;
    readonly resolved_at?: string | undefined;
}
export interface PendingInvitation extends Invitation {
    readonly status: "pending";
}
export interface AcceptedInvitation extends Invitation {
    readonly status: "accepted";
    readonly resolved_at: string;
}
export interface InvitationInput extends Principal {
    readonly ttl_seconds?: number | undefined;
}
export type HintEventType = "message.created.v1" | "message.redacted.v1";
export interface HintV1 {
    readonly schema_version: 1;
    readonly event_id: string;
    readonly event_type: HintEventType;
    readonly app: string;
    readonly conversation_id: string;
    readonly seq: number;
    readonly created_at: string;
}
export interface DiscoverPage {
    readonly conversations: PublicConversation[];
    readonly next_cursor?: string | undefined;
}
export interface InvitationPage {
    readonly invitations: PendingInvitation[];
    readonly next_cursor?: string | undefined;
}
export interface ListConversationsParams {
    readonly limit?: number | undefined;
    readonly cursor?: string | undefined;
    readonly kind?: ConversationKind | undefined;
}
export interface DiscoverConversationsParams {
    readonly limit?: number | undefined;
    readonly cursor?: string | undefined;
    readonly admission?: Admission | undefined;
}
export interface PageParams {
    readonly limit?: number | undefined;
    readonly cursor?: string | undefined;
}
export interface HistoryParams {
    readonly limit?: number | undefined;
    readonly after?: number | undefined;
    readonly before?: number | undefined;
}
export interface RequestOptions {
    readonly signal?: CancelSignal | undefined;
}
export type WsCloseClassification = "retryable" | "terminal" | "token_refresh" | "opaque_probe";
