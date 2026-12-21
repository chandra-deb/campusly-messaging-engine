package httpapi

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/metrics"
	"campusly.dev/messaging/internal/storage"
	"github.com/lib/pq"
)

type Store interface {
	Create(ctx context.Context, app, creator string, c storage.Conversation) (string, error)
	Join(ctx context.Context, app, id, who string) error
	Leave(ctx context.Context, app, id, who string) error
	RemoveMember(ctx context.Context, app, id string, target identity.Principal) error
	SetMemberRole(ctx context.Context, app, id string, target identity.Principal, role string) error
	Send(ctx context.Context, app, id, who string, input storage.Send) (storage.Message, error)
	HistoryPage(ctx context.Context, app, id, who string, opts storage.HistoryOptions) (storage.HistoryResult, error)
	ListConversations(ctx context.Context, app, who, kind, cursor string, limit int) (storage.InboxPage, error)
	DeleteGroup(ctx context.Context, app, id string, actor identity.Principal) error
	ListMembers(ctx context.Context, app, id string, actor identity.Principal, cursor string, limit int) (storage.MemberPage, error)
	AddMember(ctx context.Context, app, id string, target storage.SeedMember) error
	MarkRead(ctx context.Context, app, id, who string, seq int64) (storage.ReadState, error)
	RedactMessage(ctx context.Context, app, id, who string, seq int64) (storage.Message, error)
	Discover(ctx context.Context, app, admission, cursor string, limit int) (storage.DiscoveryPage, error)
	CreateInvitation(ctx context.Context, app, conversationID string, actor identity.Principal, input storage.CreateInviteInput) (storage.Invitation, error)
	ListRoomInvitations(ctx context.Context, app, conversationID string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error)
	RevokeInvitation(ctx context.Context, app, conversationID, inviteID string, actor identity.Principal) error
	ListIncomingInvitations(ctx context.Context, app string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error)
	AcceptInvitation(ctx context.Context, app, inviteID string, actor identity.Principal) (storage.Invitation, error)
	DeclineInvitation(ctx context.Context, app, inviteID string, actor identity.Principal) error
	CreateSubscription(ctx context.Context, app string, actor identity.Principal, input storage.SubscriptionCreate) (storage.Subscription, bool, error)
	ListSubscriptions(ctx context.Context, app string, actor identity.Principal) ([]storage.Subscription, error)
	GetSubscription(ctx context.Context, app, subID string, actor identity.Principal) (storage.Subscription, error)
	DeleteSubscription(ctx context.Context, app, subID string, actor identity.Principal) error
	LeaseDeliveries(ctx context.Context, app, subID string, actor identity.Principal, opts storage.LeaseOptions) (storage.LeaseResult, error)
	AckDeliveries(ctx context.Context, app, subID string, actor identity.Principal, items []storage.AckItem) (storage.AckResult, error)
	NackDelivery(ctx context.Context, app, subID string, actor identity.Principal, input storage.NackInput) (storage.NackResult, error)
	ExtendDelivery(ctx context.Context, app, subID string, actor identity.Principal, input storage.ExtendInput) (storage.ExtendResult, error)
	ListQuarantine(ctx context.Context, app, subID string, actor identity.Principal, cursor string, limit int) (storage.QuarantinePage, error)
	RequeueDelivery(ctx context.Context, app, subID, eventID string, actor identity.Principal) error
	ResetSubscription(ctx context.Context, app, subID string, actor identity.Principal, startMode string) (storage.Subscription, error)
}

var _ Store = storage.Store{}

type API struct {
	Store      Store
	ReadyCheck func(context.Context) error
	Auth       *identity.Verifier
	// AllowedOrigins is the exact-origin HTTP CORS allowlist.
	AllowedOrigins []string
	// DBStats, when set before serving, exposes database pool gauges on /metrics.
	DBStats func() sql.DBStats
	// ConsumerStatsFunc, when set before serving, exposes app-wide durable
	// consumer gauges on /metrics via a singleflight-coalesced bounded query.
	ConsumerStatsFunc func(context.Context) (storage.ConsumerStats, error)
	requests          atomic.Uint64
	failures          atomic.Uint64
	authFailures      atomic.Uint64
	clientErrors      atomic.Uint64
	routeCounts       [operationCount][statusClassCount]atomic.Uint64
	routeLatency      [durationRouteCount]metrics.Histogram

	consumerLeases               atomic.Uint64
	consumerAcks                 atomic.Uint64
	consumerNacks                atomic.Uint64
	consumerExtends              atomic.Uint64
	consumerReclaimedRetry       atomic.Uint64
	consumerReclaimedQuarantined atomic.Uint64
	consumerRevoked              atomic.Uint64
	consumerDeleted              atomic.Uint64
	consumerRequeued             atomic.Uint64
	consumerResets               atomic.Uint64
	consumerCursorExpired        atomic.Uint64
	consumerStatsMu              sync.Mutex
	consumerStatsInflight        *consumerStatsRead
}

type consumerStatsRead struct {
	done  chan struct{}
	stats storage.ConsumerStats
	err   error
}

type operation func(http.ResponseWriter, *http.Request, *identity.Claims) (int, error)

type operationID int

// The operation table is fixed so /metrics cardinality never depends on
// request input. not_found and method_not_allowed cover the mux fallbacks.
const (
	opProvision operationID = iota
	opJoin
	opLeave
	opRemoveMember
	opSetMemberRole
	opSend
	opHistory
	opDiscover
	opCreateInvitation
	opListRoomInvitations
	opRevokeInvitation
	opListInvitations
	opAcceptInvitation
	opDeclineInvitation
	opListConversations
	opDeleteGroup
	opListMembers
	opAddMember
	opMarkRead
	opRedactMessage
	opCreateSubscription
	opListSubscriptions
	opGetSubscription
	opDeleteSubscription
	opLeaseDeliveries
	opAckDeliveries
	opNackDelivery
	opExtendDelivery
	opListQuarantine
	opRequeueDelivery
	opResetSubscription
	opNotFound
	opMethodNotAllowed
	opCORSPreflight
	opCORSRejected
	operationCount
)

var operationNames = [operationCount]string{
	opProvision:           "provision",
	opJoin:                "join",
	opLeave:               "leave",
	opRemoveMember:        "remove_member",
	opSetMemberRole:       "set_member_role",
	opSend:                "send",
	opHistory:             "history",
	opDiscover:            "discover",
	opCreateInvitation:    "create_invitation",
	opListRoomInvitations: "list_room_invitations",
	opRevokeInvitation:    "revoke_invitation",
	opListInvitations:     "list_invitations",
	opAcceptInvitation:    "accept_invitation",
	opDeclineInvitation:   "decline_invitation",
	opListConversations:   "list_conversations",
	opDeleteGroup:         "delete_group",
	opListMembers:         "list_members",
	opAddMember:           "add_member",
	opMarkRead:            "mark_read",
	opRedactMessage:       "redact_message",
	opCreateSubscription:  "create_subscription",
	opListSubscriptions:   "list_subscriptions",
	opGetSubscription:     "get_subscription",
	opDeleteSubscription:  "delete_subscription",
	opLeaseDeliveries:     "lease_deliveries",
	opAckDeliveries:       "ack_deliveries",
	opNackDelivery:        "nack_delivery",
	opExtendDelivery:      "extend_delivery",
	opListQuarantine:      "list_quarantine",
	opRequeueDelivery:     "requeue_delivery",
	opResetSubscription:   "reset_subscription",
	opNotFound:            "not_found",
	opMethodNotAllowed:    "method_not_allowed",
	opCORSPreflight:       "cors_preflight",
	opCORSRejected:        "cors_rejected",
}

type durationRoute int

const (
	durationSend durationRoute = iota
	durationHistory
	durationOther
	durationRouteCount
)

var durationRouteNames = [durationRouteCount]string{"send", "history", "other"}

var operationDurationRoutes = [operationCount]durationRoute{
	opProvision:           durationOther,
	opJoin:                durationOther,
	opLeave:               durationOther,
	opRemoveMember:        durationOther,
	opSetMemberRole:       durationOther,
	opSend:                durationSend,
	opHistory:             durationHistory,
	opDiscover:            durationOther,
	opCreateInvitation:    durationOther,
	opListRoomInvitations: durationOther,
	opRevokeInvitation:    durationOther,
	opListInvitations:     durationOther,
	opAcceptInvitation:    durationOther,
	opDeclineInvitation:   durationOther,
	opListConversations:   durationOther,
	opDeleteGroup:         durationOther,
	opListMembers:         durationOther,
	opAddMember:           durationOther,
	opMarkRead:            durationOther,
	opRedactMessage:       durationOther,
	opCreateSubscription:  durationOther,
	opListSubscriptions:   durationOther,
	opGetSubscription:     durationOther,
	opDeleteSubscription:  durationOther,
	opLeaseDeliveries:     durationOther,
	opAckDeliveries:       durationOther,
	opNackDelivery:        durationOther,
	opExtendDelivery:      durationOther,
	opListQuarantine:      durationOther,
	opRequeueDelivery:     durationOther,
	opResetSubscription:   durationOther,
	opNotFound:            durationOther,
	opMethodNotAllowed:    durationOther,
	opCORSPreflight:       durationOther,
	opCORSRejected:        durationOther,
}

type statusClass int

const (
	status2xx statusClass = iota
	status4xx
	status5xx
	statusClassCount
)

var statusClassNames = [statusClassCount]string{"2xx", "4xx", "5xx"}

// statusClassOf maps every response code onto the three closed classes. The
// API never emits 1xx or 3xx, so no other label value can appear.
func statusClassOf(code int) statusClass {
	switch {
	case code >= 200 && code < 300:
		return status2xx
	case code >= 400 && code < 500:
		return status4xx
	default:
		return status5xx
	}
}

var (
	uuid                     = regexp.MustCompile("^[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}$")
	strictInteger            = regexp.MustCompile("^-?(0|[1-9][0-9]*)$")
	strictNonNegativeInteger = regexp.MustCompile("^(0|[1-9][0-9]*)$")
	strictPositiveInteger    = regexp.MustCompile("^[1-9][0-9]*$")
	rawMessageType           = reflect.TypeOf(json.RawMessage(nil))
	errStoreNil              = errors.New("nil store")
)

func errorCategory(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code != "" {
		return "sqlstate_" + string(pqErr.Code)
	}
	return "storage_error"
}

func storageErrorAttrs(err error) []any {
	var attrs []any
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		if pqErr.Code != "" {
			attrs = append(attrs, "sqlstate", string(pqErr.Code))
		}
		if pqErr.Table != "" {
			attrs = append(attrs, "table", pqErr.Table)
		}
		if pqErr.Constraint != "" {
			attrs = append(attrs, "constraint", pqErr.Constraint)
		}
	}
	return attrs
}

type statusCapture struct {
	header http.Header
	status int
}

func (s *statusCapture) Header() http.Header { return s.header }

func (s *statusCapture) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
}

func (s *statusCapture) Write(p []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return len(p), nil
}

// statusRecorder captures the final status of one operation while delegating
// every write unchanged. It is used only for metrics; response bytes and
// headers are never altered.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(p)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// recordOperation attributes one completed operation to its fixed route and
// status-class cell and observes its latency.
func (a *API) recordOperation(op operationID, status int, start time.Time) {
	a.routeCounts[op][statusClassOf(status)].Add(1)
	a.routeLatency[operationDurationRoutes[op]].Observe(time.Since(start))
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		write(w, http.StatusOK, map[string]string{"status": "alive"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if a.ReadyCheck == nil {
			problem(w, http.StatusServiceUnavailable, "unready")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := a.ReadyCheck(ctx); err != nil {
			problem(w, http.StatusServiceUnavailable, "unready")
			return
		}
		write(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		var consumerStats storage.ConsumerStats
		if a.ConsumerStatsFunc != nil {
			stats, err := a.consumerStats(r.Context())
			if err != nil {
				problem(w, http.StatusServiceUnavailable, "storage_unavailable")
				return
			}
			consumerStats = stats
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w,
			"# HELP messaging_requests_total Total messaging API requests processed.\n"+
				"# TYPE messaging_requests_total counter\n"+
				"messaging_requests_total %d\n"+
				"# HELP messaging_storage_errors_total Total storage operation errors returning 503.\n"+
				"# TYPE messaging_storage_errors_total counter\n"+
				"messaging_storage_errors_total %d\n"+
				"# HELP messaging_auth_failures_total Total authentication and authorization failures returning 401 or 403.\n"+
				"# TYPE messaging_auth_failures_total counter\n"+
				"messaging_auth_failures_total %d\n"+
				"# HELP messaging_client_errors_total Total client request errors returning 400, 404, 405, 409, or 410.\n"+
				"# TYPE messaging_client_errors_total counter\n"+
				"messaging_client_errors_total %d\n",
			a.requests.Load(),
			a.failures.Load(),
			a.authFailures.Load(),
			a.clientErrors.Load(),
		)
		writeAPIRouteMetrics(w, a)
		metrics.WriteHistogram(w, "messaging_api_request_duration_seconds",
			"Messaging API operation durations in seconds.", "route", []metrics.HistogramSeries{
				{Label: durationRouteNames[durationSend], Hist: &a.routeLatency[durationSend]},
				{Label: durationRouteNames[durationHistory], Hist: &a.routeLatency[durationHistory]},
				{Label: durationRouteNames[durationOther], Hist: &a.routeLatency[durationOther]},
			})
		if a.DBStats != nil {
			metrics.WriteDBPool(w, "api", a.DBStats())
		}
		writeConsumerMetrics(w, a, consumerStats)
	})
	mux.HandleFunc("POST /v1/conversations", a.authorize(opProvision, "provision", kindServiceOnly, a.create))
	mux.HandleFunc("GET /v1/conversations", a.authorize(opListConversations, "history", kindAny, a.listConversations))
	mux.HandleFunc("POST /v1/conversations/{id}/join", a.authorize(opJoin, "join", kindAny, a.join))
	mux.HandleFunc("POST /v1/conversations/{id}/leave", a.authorize(opLeave, "leave", kindAny, a.leave))
	mux.HandleFunc("POST /v1/conversations/{id}/delete", a.authorize(opDeleteGroup, "conversations:delete", kindAny, a.deleteGroup))
	mux.HandleFunc("GET /v1/conversations/{id}/members", a.authorize(opListMembers, "members:read", kindAny, a.listMembers))
	mux.HandleFunc("POST /v1/conversations/{id}/members/add", a.authorize(opAddMember, "members:write", kindServiceOnly, a.addMember))
	mux.HandleFunc("POST /v1/conversations/{id}/members/remove", a.authorize(opRemoveMember, "members:write", kindServiceOnly, a.removeMember))
	mux.HandleFunc("POST /v1/conversations/{id}/members/role", a.authorize(opSetMemberRole, "members:write", kindServiceOnly, a.setMemberRole))
	mux.HandleFunc("POST /v1/conversations/{id}/read", a.authorize(opMarkRead, "history", kindAny, a.markRead))
	mux.HandleFunc("POST /v1/conversations/{id}/messages", a.authorize(opSend, "send", kindAny, a.send))
	mux.HandleFunc("GET /v1/conversations/{id}/messages", a.authorize(opHistory, "history", kindAny, a.history))
	mux.HandleFunc("POST /v1/conversations/{id}/messages/{seq}/redact", a.authorize(opRedactMessage, "send", kindAny, a.redactMessage))
	mux.HandleFunc("GET /v1/discover/conversations", a.authorize(opDiscover, "discover", kindAny, a.discover))
	mux.HandleFunc("POST /v1/conversations/{id}/invitations", a.authorize(opCreateInvitation, "invites:write", kindAny, a.createInvitation))
	mux.HandleFunc("GET /v1/conversations/{id}/invitations", a.authorize(opListRoomInvitations, "invites:read", kindAny, a.listRoomInvitations))
	mux.HandleFunc("POST /v1/conversations/{id}/invitations/{invite_id}/revoke", a.authorize(opRevokeInvitation, "invites:write", kindAny, a.revokeInvitation))
	mux.HandleFunc("GET /v1/invitations", a.authorize(opListInvitations, "invites:read", kindAny, a.listInvitations))
	mux.HandleFunc("POST /v1/invitations/{invite_id}/accept", a.authorize(opAcceptInvitation, "join", kindAny, a.acceptInvitation))
	mux.HandleFunc("POST /v1/invitations/{invite_id}/decline", a.authorize(opDeclineInvitation, "join", kindAny, a.declineInvitation))
	mux.HandleFunc("POST /v1/subscriptions", a.authorize(opCreateSubscription, "events:consume", kindAgentOnly, a.createSubscription))
	mux.HandleFunc("GET /v1/subscriptions", a.authorize(opListSubscriptions, "events:consume", kindAgentOnly, a.listSubscriptions))
	mux.HandleFunc("GET /v1/subscriptions/{sub_id}", a.authorize(opGetSubscription, "events:consume", kindAgentOnly, a.getSubscription))
	mux.HandleFunc("POST /v1/subscriptions/{sub_id}/delete", a.authorize(opDeleteSubscription, "events:consume", kindAgentOnly, a.deleteSubscription))
	mux.HandleFunc("POST /v1/subscriptions/{sub_id}/lease", a.authorize(opLeaseDeliveries, "events:consume", kindAgentOnly, a.leaseDeliveries))
	mux.HandleFunc("POST /v1/subscriptions/{sub_id}/ack", a.authorize(opAckDeliveries, "events:consume", kindAgentOnly, a.ackDeliveries))
	mux.HandleFunc("POST /v1/subscriptions/{sub_id}/nack", a.authorize(opNackDelivery, "events:consume", kindAgentOnly, a.nackDelivery))
	mux.HandleFunc("POST /v1/subscriptions/{sub_id}/extend", a.authorize(opExtendDelivery, "events:consume", kindAgentOnly, a.extendDelivery))
	mux.HandleFunc("GET /v1/subscriptions/{sub_id}/quarantine", a.authorize(opListQuarantine, "events:consume", kindAgentOnly, a.listQuarantine))
	mux.HandleFunc("POST /v1/subscriptions/{sub_id}/quarantine/{event_id}/requeue", a.authorize(opRequeueDelivery, "events:consume", kindAgentOnly, a.requeueDelivery))
	mux.HandleFunc("POST /v1/subscriptions/{sub_id}/reset", a.authorize(opResetSubscription, "events:consume", kindAgentOnly, a.resetSubscription))

	return a.wrapCORS(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.RequestURI == "*" {
			mux.ServeHTTP(w, r)
			return
		}
		h, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		rec := &statusCapture{header: make(http.Header)}
		h.ServeHTTP(rec, r)
		switch rec.status {
		case http.StatusMethodNotAllowed:
			if allow := rec.header.Get("Allow"); allow != "" {
				w.Header().Set("Allow", allow)
			}
			w.Header().Set("Cache-Control", "no-store")
			a.requests.Add(1)
			a.clientErrors.Add(1)
			problem(w, http.StatusMethodNotAllowed, "method_not_allowed")
			a.recordOperation(opMethodNotAllowed, http.StatusMethodNotAllowed, start)
			if strings.HasPrefix(r.URL.Path, "/v1/") {
				slog.Info("request completed",
					"operation", "method_not_allowed",
					"status", http.StatusMethodNotAllowed,
					"outcome", "method_not_allowed",
					"duration_ms", time.Since(start).Milliseconds(),
				)
			}
		case http.StatusNotFound:
			w.Header().Set("Cache-Control", "no-store")
			a.requests.Add(1)
			a.clientErrors.Add(1)
			problem(w, http.StatusNotFound, "unavailable")
			a.recordOperation(opNotFound, http.StatusNotFound, start)
			if strings.HasPrefix(r.URL.Path, "/v1/") {
				slog.Info("request completed",
					"operation", "not_found",
					"status", http.StatusNotFound,
					"outcome", "unavailable",
					"duration_ms", time.Since(start).Milliseconds(),
				)
			}
		default:
			mux.ServeHTTP(w, r)
		}
	}))
}

type principalKind int

const (
	kindAny principalKind = iota
	kindServiceOnly
	kindAgentOnly
)

func (a *API) authorize(opName operationID, scope string, kind principalKind, op operation) http.HandlerFunc {
	name := operationNames[opName]
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		a.requests.Add(1)
		w.Header().Set("Cache-Control", "no-store")
		rec := &statusRecorder{ResponseWriter: w}
		// Record the completed operation after its response write, including
		// auth denials and error mappings produced by this wrapper.
		defer func() {
			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			a.recordOperation(opName, status, start)
		}()

		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || raw == "" || a.Auth == nil {
			a.authFailures.Add(1)
			problem(rec, http.StatusUnauthorized, "invalid_credential")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusUnauthorized,
				"outcome", "invalid_credential",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		c, err := a.Auth.Verify(raw)
		if err != nil {
			a.authFailures.Add(1)
			problem(rec, http.StatusUnauthorized, "invalid_credential")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusUnauthorized,
				"outcome", "invalid_credential",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		if !c.Allows(scope) ||
			(kind == kindServiceOnly && c.Kind != "service") ||
			(kind == kindAgentOnly && c.Kind != "agent") {
			a.authFailures.Add(1)
			problem(rec, http.StatusForbidden, "scope_denied")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusForbidden,
				"outcome", "scope_denied",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		for _, key := range []string{"id", "invite_id", "sub_id", "event_id"} {
			if value := r.PathValue(key); value != "" && !uuid.MatchString(value) {
				a.clientErrors.Add(1)
				problem(rec, http.StatusBadRequest, "invalid_request")
				slog.Info("request completed",
					"operation", name,
					"status", http.StatusBadRequest,
					"outcome", "invalid_request",
					"duration_ms", time.Since(start).Milliseconds(),
				)
				return
			}
		}

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		status, err := op(rec, r.WithContext(ctx), c)
		switch {
		case err == nil:
			slog.Info("request completed",
				"operation", name,
				"status", status,
				"outcome", "ok",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrInvalid):
			a.clientErrors.Add(1)
			problem(rec, http.StatusBadRequest, "invalid_request")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusBadRequest,
				"outcome", "invalid_request",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrConflict):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "key_conflict")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "key_conflict",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrLastManager):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "last_manager")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "last_manager",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrAlreadyMember):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "already_member")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "already_member",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrInvitePending):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "invite_pending")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "invite_pending",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrInviteAccepted):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "invite_accepted")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "invite_accepted",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrRecallWindowExpired):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "recall_window_expired")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "recall_window_expired",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrReplyTargetNotFound):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "reply_target_not_found")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "reply_target_not_found",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrMentionNotMember):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "mention_not_member")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "mention_not_member",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrLeaseLost):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "lease_lost")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "lease_lost",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrNotQuarantined):
			a.clientErrors.Add(1)
			problem(rec, http.StatusConflict, "not_quarantined")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusConflict,
				"outcome", "not_quarantined",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrCursorExpired):
			a.clientErrors.Add(1)
			problem(rec, http.StatusGone, "cursor_expired")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusGone,
				"outcome", "cursor_expired",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrHidden):
			a.clientErrors.Add(1)
			problem(rec, http.StatusNotFound, "unavailable")
			slog.Info("request completed",
				"operation", name,
				"status", http.StatusNotFound,
				"outcome", "unavailable",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		default:
			a.failures.Add(1)
			cat := errorCategory(err)
			problem(rec, http.StatusServiceUnavailable, "storage_unavailable")
			attrs := []any{
				"operation", name,
				"status", http.StatusServiceUnavailable,
				"outcome", "storage_unavailable",
				"duration_ms", time.Since(start).Milliseconds(),
				"category", cat,
			}
			attrs = append(attrs, storageErrorAttrs(err)...)
			slog.Error("storage operation failed", attrs...)
		}
	}
}

// writeAPIRouteMetrics emits the fixed route x status-class counter grid. All
// cells are always present so dashboards do not depend on traffic patterns.
func (a *API) consumerStats(ctx context.Context) (storage.ConsumerStats, error) {
	if a.ConsumerStatsFunc == nil {
		return storage.ConsumerStats{}, nil
	}
	if err := ctx.Err(); err != nil {
		return storage.ConsumerStats{}, err
	}
	a.consumerStatsMu.Lock()
	call := a.consumerStatsInflight
	if call == nil {
		call = &consumerStatsRead{done: make(chan struct{})}
		a.consumerStatsInflight = call
		go func() {
			qctx, cancel := context.WithTimeout(context.Background(), consumerStatsTimeout)
			defer cancel()
			call.stats, call.err = a.ConsumerStatsFunc(qctx)
			if call.err != nil {
				a.failures.Add(1)
				attrs := []any{
					"operation", "consumer_stats",
					"outcome", "error",
					"category", errorCategory(call.err),
				}
				attrs = append(attrs, storageErrorAttrs(call.err)...)
				slog.Error("consumer stats operation failed", attrs...)
			}
			a.consumerStatsMu.Lock()
			a.consumerStatsInflight = nil
			close(call.done)
			a.consumerStatsMu.Unlock()
		}()
	}
	a.consumerStatsMu.Unlock()
	timer := time.NewTimer(consumerStatsTimeout + 50*time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return storage.ConsumerStats{}, ctx.Err()
	case <-timer.C:
		return storage.ConsumerStats{}, context.DeadlineExceeded
	case <-call.done:
		return call.stats, call.err
	}
}

const consumerStatsTimeout = 500 * time.Millisecond

func writeConsumerMetrics(out io.Writer, a *API, s storage.ConsumerStats) {
	counter := func(name, help string, value uint64) {
		name = "messaging_consumer_" + name
		fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, value)
	}
	gauge := func(name, help string, value any) {
		name = "messaging_consumer_" + name
		fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s gauge\n%s %v\n", name, help, name, name, value)
	}
	counter("leases_total", "Successful durable consumer lease operations.", a.consumerLeases.Load())
	counter("acks_total", "Successful durable consumer ack operations.", a.consumerAcks.Load())
	counter("nacks_total", "Successful durable consumer nack operations.", a.consumerNacks.Load())
	counter("extends_total", "Successful durable consumer lease extend operations.", a.consumerExtends.Load())
	counter("reclaimed_retry_total", "Expired leases reclaimed for retry.", a.consumerReclaimedRetry.Load())
	counter("reclaimed_quarantined_total", "Expired leases reclaimed into quarantine.", a.consumerReclaimedQuarantined.Load())
	counter("revoked_total", "Durable deliveries revoked due to lost membership or access.", a.consumerRevoked.Load())
	counter("deleted_total", "Durable deliveries marked deleted because content is gone.", a.consumerDeleted.Load())
	counter("requeued_total", "Quarantined deliveries requeued.", a.consumerRequeued.Load())
	counter("resets_total", "Subscription resets.", a.consumerResets.Load())
	counter("cursor_expired_total", "Lease operations rejected with cursor_expired.", a.consumerCursorExpired.Load())
	gauge("subscriptions", "Durable consumer subscriptions.", s.Subscriptions)
	gauge("unsequenced_events", "Durable events awaiting sequencing.", s.UnsequencedEvents)
	gauge("lag_events", "Total durable consumer lag in events.", s.LagEvents)
	age := s.OldestPendingAgeSeconds
	if math.IsNaN(age) || math.IsInf(age, 0) || age < 0 {
		age = 0
	}
	gauge("oldest_pending_age_seconds", "Age of the oldest pending delivery in seconds.", strconv.FormatFloat(age, 'f', -1, 64))
	gauge("active_leases", "Active durable consumer leases.", s.ActiveLeases)
	gauge("quarantined_events", "Quarantined durable deliveries.", s.QuarantinedEvents)
	gauge("expired_subscriptions", "Subscriptions with an expired cursor.", s.ExpiredSubscriptions)
}

func writeAPIRouteMetrics(out io.Writer, a *API) {
	fmt.Fprint(out, "# HELP messaging_api_requests_total Total messaging API operations by route and response class.\n"+
		"# TYPE messaging_api_requests_total counter\n")
	for op := operationID(0); op < operationCount; op++ {
		for class := statusClass(0); class < statusClassCount; class++ {
			fmt.Fprintf(out, "messaging_api_requests_total{route=%q,status=%q} %d\n",
				operationNames[op], statusClassNames[class], a.routeCounts[op][class].Load())
		}
	}
}

func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func problem(w http.ResponseWriter, status int, code string) {
	write(w, status, map[string]string{"error": code})
}

func read(w http.ResponseWriter, r *http.Request, v any) error {
	if r.Body == nil {
		return storage.ErrInvalid
	}
	if cts := r.Header.Values("Content-Type"); len(cts) > 0 {
		if len(cts) != 1 {
			return storage.ErrInvalid
		}
		mediaType, _, err := mime.ParseMediaType(cts[0])
		if err != nil || mediaType != "application/json" {
			return storage.ErrInvalid
		}
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 65536))
	if err != nil || len(raw) == 0 {
		return storage.ErrInvalid
	}
	if err := validateStrictJSON(raw, reflect.TypeOf(v).Elem()); err != nil {
		return storage.ErrInvalid
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return storage.ErrInvalid
	}
	return nil
}

// validateStrictJSON enforces exact case-sensitive struct JSON keys, forbids
// duplicate keys, rejects null for string/slice fields, and requires a single
// top-level JSON value with no trailing tokens.
func validateStrictJSON(raw []byte, target reflect.Type) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := validateStrictValue(dec, target); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return storage.ErrInvalid
	}
	return nil
}

func validateStrictValue(dec *json.Decoder, t reflect.Type) error {
	if t == rawMessageType {
		return validateStrictRawObject(dec)
	}
	switch t.Kind() {
	case reflect.Struct:
		tok, err := dec.Token()
		if err != nil || tok != json.Delim('{') {
			return storage.ErrInvalid
		}
		fields := make(map[string]reflect.Type, t.NumField())
		for i := range t.NumField() {
			f := t.Field(i)
			tag := f.Tag.Get("json")
			if tag == "" || tag == "-" {
				continue
			}
			name, _, _ := strings.Cut(tag, ",")
			if name != "" {
				fields[name] = f.Type
			}
		}
		seen := make(map[string]bool, len(fields))
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return storage.ErrInvalid
			}
			key, ok := keyTok.(string)
			if !ok || seen[key] {
				return storage.ErrInvalid
			}
			ft, ok := fields[key]
			if !ok {
				return storage.ErrInvalid
			}
			seen[key] = true
			if err := validateStrictValue(dec, ft); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim('}') {
			return storage.ErrInvalid
		}
		return nil
	case reflect.Slice:
		tok, err := dec.Token()
		if err != nil || tok != json.Delim('[') {
			return storage.ErrInvalid
		}
		for dec.More() {
			if err := validateStrictValue(dec, t.Elem()); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim(']') {
			return storage.ErrInvalid
		}
		return nil
	case reflect.String:
		tok, err := dec.Token()
		if err != nil {
			return storage.ErrInvalid
		}
		if _, ok := tok.(string); !ok {
			return storage.ErrInvalid
		}
		return nil
	case reflect.Pointer:
		return validateStrictValue(dec, t.Elem())
	case reflect.Int, reflect.Int64:
		tok, err := dec.Token()
		if err != nil {
			return storage.ErrInvalid
		}
		num, ok := tok.(json.Number)
		if !ok || !strictInteger.MatchString(num.String()) {
			return storage.ErrInvalid
		}
		if _, err := strconv.ParseInt(num.String(), 10, t.Bits()); err != nil {
			return storage.ErrInvalid
		}
		return nil
	default:
		return storage.ErrInvalid
	}
}

// validateStrictRawObject consumes one balanced JSON object from dec for a
// json.RawMessage field. The top-level token must be '{' so null, arrays and
// scalars are rejected; nested content is validated later by storage.
func validateStrictRawObject(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return storage.ErrInvalid
	}
	stack := []json.Delim{'{'}
	for len(stack) > 0 {
		tok, err = dec.Token()
		if err != nil {
			return storage.ErrInvalid
		}
		switch tok {
		case json.Delim('{'), json.Delim('['):
			stack = append(stack, tok.(json.Delim))
		case json.Delim('}'), json.Delim(']'):
			open := stack[len(stack)-1]
			if (open == '{' && tok != json.Delim('}')) || (open == '[' && tok != json.Delim(']')) {
				return storage.ErrInvalid
			}
			stack = stack[:len(stack)-1]
		}
	}
	return nil
}

// requireEmptyBody rejects any non-empty request body (including "{}", whitespace,
// or a JSON object) with storage.ErrInvalid, which the caller maps to 400.
// Positive Content-Length fails immediately; unknown/chunked lengths are bounded
// by a zero-byte MaxBytesReader so net/http closes the connection on payload bytes.
func requireEmptyBody(w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength > 0 {
		return storage.ErrInvalid
	}
	if r.Body == nil {
		return nil
	}
	if _, err := io.Copy(io.Discard, http.MaxBytesReader(w, r.Body, 0)); err != nil {
		return storage.ErrInvalid
	}
	return nil
}

func (a *API) create(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req storage.Conversation
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if err := req.Validate(); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	id, err := a.Store.Create(r.Context(), c.App, c.Principal().ID(), req)
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, map[string]string{"id": id})
	return http.StatusOK, nil
}

func (a *API) join(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.Join(r.Context(), c.App, r.PathValue("id"), c.Principal().ID()); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

func (a *API) leave(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.Leave(r.Context(), c.App, r.PathValue("id"), c.Principal().ID()); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

func (a *API) removeMember(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req identity.Principal
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if !req.Valid() {
		return 0, storage.ErrInvalid
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.RemoveMember(r.Context(), c.App, r.PathValue("id"), req); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

func (a *API) setMemberRole(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req struct {
		Kind    string `json:"kind"`
		Subject string `json:"sub"`
		Role    string `json:"role"`
	}
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	target := identity.Principal{Kind: req.Kind, Subject: req.Subject}
	if !target.Valid() || (req.Role != "member" && req.Role != "manager") {
		return 0, storage.ErrInvalid
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.SetMemberRole(r.Context(), c.App, r.PathValue("id"), target, req.Role); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

func (a *API) send(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req storage.Send
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if err := req.Validate(); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	m, err := a.Store.Send(r.Context(), c.App, r.PathValue("id"), c.Principal().ID(), req)
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, m)
	return http.StatusOK, nil
}

func parseStrictLimit(raw string) (int, bool) {
	if !strictPositiveInteger.MatchString(raw) {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 1 || n > 100 {
		return 0, false
	}
	return int(n), true
}

func parseStrictNonNegativeInt64(raw string) (int64, bool) {
	if !strictNonNegativeInteger.MatchString(raw) {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

func parseStrictPositiveInt64(raw string) (int64, bool) {
	if !strictPositiveInteger.MatchString(raw) {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

func parseHistoryQuery(rawQuery string) (storage.HistoryOptions, error) {
	opts := storage.HistoryOptions{Limit: 50}
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return storage.HistoryOptions{}, storage.ErrInvalid
	}
	for key, vals := range q {
		if len(vals) != 1 {
			return storage.HistoryOptions{}, storage.ErrInvalid
		}
		switch key {
		case "limit":
			limit, ok := parseStrictLimit(vals[0])
			if !ok {
				return storage.HistoryOptions{}, storage.ErrInvalid
			}
			opts.Limit = limit
		case "after":
			after, ok := parseStrictNonNegativeInt64(vals[0])
			if !ok {
				return storage.HistoryOptions{}, storage.ErrInvalid
			}
			opts.After = &after
		case "before":
			before, ok := parseStrictPositiveInt64(vals[0])
			if !ok {
				return storage.HistoryOptions{}, storage.ErrInvalid
			}
			opts.Before = &before
		default:
			return storage.HistoryOptions{}, storage.ErrInvalid
		}
	}
	if opts.After != nil && opts.Before != nil {
		return storage.HistoryOptions{}, storage.ErrInvalid
	}
	return opts, nil
}

func (a *API) history(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	opts, err := parseHistoryQuery(r.URL.RawQuery)
	if err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	result, err := a.Store.HistoryPage(r.Context(), c.App, r.PathValue("id"), c.Principal().ID(), opts)
	if err != nil {
		return 0, err
	}
	if result.Messages == nil {
		result.Messages = []storage.Message{}
	}
	write(w, http.StatusOK, result)
	return http.StatusOK, nil
}

func (a *API) listConversations(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	q, err := parsePageQuery(r.URL.RawQuery, false, true)
	if err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	page, err := a.Store.ListConversations(r.Context(), c.App, c.Principal().ID(), q.kind, q.cursor, q.limit)
	if err != nil {
		return 0, err
	}
	if page.Conversations == nil {
		page.Conversations = []storage.InboxConversation{}
	}
	write(w, http.StatusOK, page)
	return http.StatusOK, nil
}

func (a *API) deleteGroup(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.DeleteGroup(r.Context(), c.App, r.PathValue("id"), c.Principal()); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

func (a *API) listMembers(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	_, cursor, limit, err := parseListQuery(r.URL.RawQuery, false)
	if err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	page, err := a.Store.ListMembers(r.Context(), c.App, r.PathValue("id"), c.Principal(), cursor, limit)
	if err != nil {
		return 0, err
	}
	if page.Members == nil {
		page.Members = []storage.Member{}
	}
	write(w, http.StatusOK, page)
	return http.StatusOK, nil
}

func (a *API) addMember(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req storage.SeedMember
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if !req.Principal().Valid() {
		return 0, storage.ErrInvalid
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.AddMember(r.Context(), c.App, r.PathValue("id"), req); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

func (a *API) markRead(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req struct {
		Seq *int64 `json:"seq"`
	}
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if req.Seq == nil || *req.Seq < 0 {
		return 0, storage.ErrInvalid
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	state, err := a.Store.MarkRead(r.Context(), c.App, r.PathValue("id"), c.Principal().ID(), *req.Seq)
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, state)
	return http.StatusOK, nil
}

func (a *API) redactMessage(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	seq, ok := parseStrictPositiveInt64(r.PathValue("seq"))
	if !ok {
		return 0, storage.ErrInvalid
	}
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	m, err := a.Store.RedactMessage(r.Context(), c.App, r.PathValue("id"), c.Principal().ID(), seq)
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, m)
	return http.StatusOK, nil
}

// pageQuery is the parsed form of the shared list pagination query. Each list
// endpoint opts into the extra filters it accepts.
type pageQuery struct {
	admission string
	kind      string
	cursor    string
	limit     int
}

func parsePageQuery(rawQuery string, allowAdmission, allowKind bool) (pageQuery, error) {
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return pageQuery{}, storage.ErrInvalid
	}
	out := pageQuery{limit: 50}
	for key, vals := range q {
		if len(vals) != 1 {
			return pageQuery{}, storage.ErrInvalid
		}
		switch key {
		case "limit":
			limit, ok := parseStrictLimit(vals[0])
			if !ok {
				return pageQuery{}, storage.ErrInvalid
			}
			out.limit = limit
		case "cursor":
			out.cursor = vals[0]
			if len(out.cursor) < 1 || len(out.cursor) > 256 {
				return pageQuery{}, storage.ErrInvalid
			}
		case "kind":
			if !allowKind {
				return pageQuery{}, storage.ErrInvalid
			}
			out.kind = vals[0]
			if out.kind != "direct" && out.kind != "group" {
				return pageQuery{}, storage.ErrInvalid
			}
		case "admission":
			if !allowAdmission {
				return pageQuery{}, storage.ErrInvalid
			}
			out.admission = vals[0]
			if out.admission != "open" && out.admission != "managed" {
				return pageQuery{}, storage.ErrInvalid
			}
		default:
			return pageQuery{}, storage.ErrInvalid
		}
	}
	return out, nil
}

// parseListQuery enforces the shared list pagination contract: limit defaults
// to 50 and stays within 1..100, cursor is optional and 1..256 bytes otherwise,
// and duplicate or unknown parameters are rejected. Discovery additionally
// accepts an optional exact admission of "open" or "managed".
func parseListQuery(rawQuery string, allowAdmission bool) (admission, cursor string, limit int, err error) {
	q, err := parsePageQuery(rawQuery, allowAdmission, false)
	if err != nil {
		return "", "", 0, err
	}
	return q.admission, q.cursor, q.limit, nil
}

func (a *API) discover(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	admission, cursor, limit, err := parseListQuery(r.URL.RawQuery, true)
	if err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	page, err := a.Store.Discover(r.Context(), c.App, admission, cursor, limit)
	if err != nil {
		return 0, err
	}
	if page.Conversations == nil {
		page.Conversations = []storage.PublicConversation{}
	}
	write(w, http.StatusOK, page)
	return http.StatusOK, nil
}

func (a *API) createInvitation(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req storage.CreateInviteInput
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if _, _, err := req.Validate(); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	inv, err := a.Store.CreateInvitation(r.Context(), c.App, r.PathValue("id"), c.Principal(), req)
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, inv)
	return http.StatusOK, nil
}

func (a *API) listRoomInvitations(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	_, cursor, limit, err := parseListQuery(r.URL.RawQuery, false)
	if err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	page, err := a.Store.ListRoomInvitations(r.Context(), c.App, r.PathValue("id"), c.Principal(), cursor, limit)
	if err != nil {
		return 0, err
	}
	if page.Invitations == nil {
		page.Invitations = []storage.Invitation{}
	}
	write(w, http.StatusOK, page)
	return http.StatusOK, nil
}

func (a *API) revokeInvitation(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.RevokeInvitation(r.Context(), c.App, r.PathValue("id"), r.PathValue("invite_id"), c.Principal()); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

func (a *API) listInvitations(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	_, cursor, limit, err := parseListQuery(r.URL.RawQuery, false)
	if err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	page, err := a.Store.ListIncomingInvitations(r.Context(), c.App, c.Principal(), cursor, limit)
	if err != nil {
		return 0, err
	}
	if page.Invitations == nil {
		page.Invitations = []storage.Invitation{}
	}
	write(w, http.StatusOK, page)
	return http.StatusOK, nil
}

func (a *API) acceptInvitation(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	inv, err := a.Store.AcceptInvitation(r.Context(), c.App, r.PathValue("invite_id"), c.Principal())
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, inv)
	return http.StatusOK, nil
}

func (a *API) declineInvitation(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.DeclineInvitation(r.Context(), c.App, r.PathValue("invite_id"), c.Principal()); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}
