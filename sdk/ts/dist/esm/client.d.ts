import type { TokenManager } from "./token_manager.js";
import type { AcceptedInvitation, ConversationInput, DiscoverConversationsParams, DiscoverPage, HistoryParams, HistoryResponse, InboxPage, InvitationInput, InvitationPage, ListConversationsParams, MemberPage, MemberRoleInput, MemberSeed, Message, PageParams, PendingInvitation, Principal, ProvisionResponse, ReadState, RequestOptions, SendInput } from "./types.js";
import type { HttpTransport } from "./transports.js";
export type TokenSource = TokenManager | (() => string | Promise<string>);
export interface MessagingClientOptions {
    readonly baseUrl: string;
    readonly http: HttpTransport;
    readonly tokens: TokenSource;
    readonly validateMetadata?: boolean | undefined;
}
export declare class MessagingClient {
    readonly baseUrl: string;
    readonly tokens: TokenSource;
    private readonly http;
    private readonly validateMetadataEnabled;
    constructor(options: MessagingClientOptions);
    private acquireToken;
    private urlFor;
    private sendOnce;
    private execute;
    private parseBody;
    private requestJson;
    private requestVoid;
    private conversationPath;
    private invitationPath;
    provisionConversation(input: ConversationInput, options?: RequestOptions): Promise<ProvisionResponse>;
    listConversations(params?: ListConversationsParams, options?: RequestOptions): Promise<InboxPage>;
    discoverConversations(params?: DiscoverConversationsParams, options?: RequestOptions): Promise<DiscoverPage>;
    joinOpenGroup(conversationId: string, options?: RequestOptions): Promise<void>;
    leaveGroup(conversationId: string, options?: RequestOptions): Promise<void>;
    deleteGroup(conversationId: string, options?: RequestOptions): Promise<void>;
    listMembers(conversationId: string, params?: PageParams, options?: RequestOptions): Promise<MemberPage>;
    addMember(conversationId: string, input: MemberSeed, options?: RequestOptions): Promise<void>;
    removeMember(conversationId: string, input: Principal, options?: RequestOptions): Promise<void>;
    setMemberRole(conversationId: string, input: MemberRoleInput, options?: RequestOptions): Promise<void>;
    markRead(conversationId: string, seq: number | {
        readonly seq: number;
    }, options?: RequestOptions): Promise<ReadState>;
    sendMessage(conversationId: string, input: SendInput, options?: RequestOptions): Promise<Message>;
    getHistory(conversationId: string, params?: HistoryParams, options?: RequestOptions): Promise<HistoryResponse>;
    getHistoryMessages(conversationId: string, params?: HistoryParams, options?: RequestOptions): Promise<Message[]>;
    redactMessage(conversationId: string, seq: number | string | {
        readonly seq: number | string;
    }, options?: RequestOptions): Promise<Message>;
    createInvitation(conversationId: string, input: InvitationInput, options?: RequestOptions): Promise<PendingInvitation>;
    listRoomInvitations(conversationId: string, params?: PageParams, options?: RequestOptions): Promise<InvitationPage>;
    revokeInvitation(conversationId: string, inviteId: string, options?: RequestOptions): Promise<void>;
    listIncomingInvitations(params?: PageParams, options?: RequestOptions): Promise<InvitationPage>;
    acceptInvitation(inviteId: string, options?: RequestOptions): Promise<AcceptedInvitation>;
    declineInvitation(inviteId: string, options?: RequestOptions): Promise<void>;
}
