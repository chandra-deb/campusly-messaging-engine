package httpapi

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/storage"
	"github.com/golang-jwt/jwt/v5"
	"github.com/lib/pq"
)

const (
	testRoomID   = "11111111-2222-3333-4444-555555555555"
	testInviteID = "99999999-8888-7777-6666-555555555555"
)

type fakeStore struct {
	createFn                  func(ctx context.Context, app, creator string, c storage.Conversation) (string, error)
	joinFn                    func(ctx context.Context, app, id, who string) error
	leaveFn                   func(ctx context.Context, app, id, who string) error
	removeMemberFn            func(ctx context.Context, app, id string, target identity.Principal) error
	setMemberRoleFn           func(ctx context.Context, app, id string, target identity.Principal, role string) error
	sendFn                    func(ctx context.Context, app, id, who string, input storage.Send) (storage.Message, error)
	historyFn                 func(ctx context.Context, app, id, who string, after int64, limit int) ([]storage.Message, error)
	discoverFn                func(ctx context.Context, app, admission, cursor string, limit int) (storage.DiscoveryPage, error)
	createInvitationFn        func(ctx context.Context, app, conversationID string, actor identity.Principal, input storage.CreateInviteInput) (storage.Invitation, error)
	listRoomInvitationsFn     func(ctx context.Context, app, conversationID string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error)
	revokeInvitationFn        func(ctx context.Context, app, conversationID, inviteID string, actor identity.Principal) error
	listIncomingInvitationsFn func(ctx context.Context, app string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error)
	acceptInvitationFn        func(ctx context.Context, app, inviteID string, actor identity.Principal) (storage.Invitation, error)
	declineInvitationFn       func(ctx context.Context, app, inviteID string, actor identity.Principal) error
}

func (f *fakeStore) Create(ctx context.Context, app, creator string, c storage.Conversation) (string, error) {
	if f.createFn != nil {
		return f.createFn(ctx, app, creator, c)
	}
	return testRoomID, nil
}

func (f *fakeStore) Join(ctx context.Context, app, id, who string) error {
	if f.joinFn != nil {
		return f.joinFn(ctx, app, id, who)
	}
	return nil
}

func (f *fakeStore) Leave(ctx context.Context, app, id, who string) error {
	if f.leaveFn != nil {
		return f.leaveFn(ctx, app, id, who)
	}
	return nil
}

func (f *fakeStore) RemoveMember(ctx context.Context, app, id string, target identity.Principal) error {
	if f.removeMemberFn != nil {
		return f.removeMemberFn(ctx, app, id, target)
	}
	return nil
}

func (f *fakeStore) SetMemberRole(ctx context.Context, app, id string, target identity.Principal, role string) error {
	if f.setMemberRoleFn != nil {
		return f.setMemberRoleFn(ctx, app, id, target, role)
	}
	return nil
}

func (f *fakeStore) Send(ctx context.Context, app, id, who string, input storage.Send) (storage.Message, error) {
	if f.sendFn != nil {
		return f.sendFn(ctx, app, id, who, input)
	}
	return storage.Message{ID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", Sequence: 1, Sender: who, Text: input.Text}, nil
}

func (f *fakeStore) History(ctx context.Context, app, id, who string, after int64, limit int) ([]storage.Message, error) {
	if f.historyFn != nil {
		return f.historyFn(ctx, app, id, who, after, limit)
	}
	return []storage.Message{}, nil
}

func (f *fakeStore) Discover(ctx context.Context, app, admission, cursor string, limit int) (storage.DiscoveryPage, error) {
	if f.discoverFn != nil {
		return f.discoverFn(ctx, app, admission, cursor, limit)
	}
	return storage.DiscoveryPage{Conversations: []storage.PublicConversation{}}, nil
}

func (f *fakeStore) CreateInvitation(ctx context.Context, app, conversationID string, actor identity.Principal, input storage.CreateInviteInput) (storage.Invitation, error) {
	if f.createInvitationFn != nil {
		return f.createInvitationFn(ctx, app, conversationID, actor, input)
	}
	return storage.Invitation{
		ID: testInviteID, ConversationID: testRoomID, Inviter: "service:test", Invitee: "human:test", Status: "pending",
		CreatedAt: "2026-12-04T00:00:00.000000Z", ExpiresAt: "2026-12-05T00:00:00.000000Z",
	}, nil
}

func (f *fakeStore) ListRoomInvitations(ctx context.Context, app, conversationID string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error) {
	if f.listRoomInvitationsFn != nil {
		return f.listRoomInvitationsFn(ctx, app, conversationID, actor, cursor, limit)
	}
	return storage.InvitationPage{Invitations: []storage.Invitation{}}, nil
}

func (f *fakeStore) RevokeInvitation(ctx context.Context, app, conversationID, inviteID string, actor identity.Principal) error {
	if f.revokeInvitationFn != nil {
		return f.revokeInvitationFn(ctx, app, conversationID, inviteID, actor)
	}
	return nil
}

func (f *fakeStore) ListIncomingInvitations(ctx context.Context, app string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error) {
	if f.listIncomingInvitationsFn != nil {
		return f.listIncomingInvitationsFn(ctx, app, actor, cursor, limit)
	}
	return storage.InvitationPage{Invitations: []storage.Invitation{}}, nil
}

func (f *fakeStore) AcceptInvitation(ctx context.Context, app, inviteID string, actor identity.Principal) (storage.Invitation, error) {
	if f.acceptInvitationFn != nil {
		return f.acceptInvitationFn(ctx, app, inviteID, actor)
	}
	return storage.Invitation{
		ID: testInviteID, ConversationID: testRoomID, Inviter: "service:test", Invitee: "human:test", Status: "accepted",
		CreatedAt: "2026-12-04T00:00:00.000000Z", ExpiresAt: "2026-12-05T00:00:00.000000Z", ResolvedAt: "2026-12-04T00:00:01.000000Z",
	}, nil
}

func (f *fakeStore) DeclineInvitation(ctx context.Context, app, inviteID string, actor identity.Principal) error {
	if f.declineInvitationFn != nil {
		return f.declineInvitationFn(ctx, app, inviteID, actor)
	}
	return nil
}

type testAuth struct {
	verifier *identity.Verifier
	priv     ed25519.PrivateKey
}

func newTestAuth(t *testing.T) *testAuth {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	keyFile := filepath.Join(t.TempDir(), "public.json")
	raw, err := json.Marshal(map[string]string{
		"k1": base64.StdEncoding.EncodeToString(pub),
	})
	if err != nil {
		t.Fatalf("marshal keyring: %v", err)
	}
	if err := os.WriteFile(keyFile, raw, 0o600); err != nil {
		t.Fatalf("write keyring: %v", err)
	}
	v, err := identity.Load("test-issuer", "test-app", keyFile)
	if err != nil {
		t.Fatalf("load verifier: %v", err)
	}
	return &testAuth{verifier: v, priv: priv}
}

func (a *testAuth) token(t *testing.T, kind, sub, scope string) string {
	t.Helper()
	now := time.Now().Truncate(time.Second)
	claims := identity.Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "test-issuer",
			Audience:  jwt.ClaimStrings{identity.Audience},
			Subject:   sub,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(2 * time.Minute)),
		},
		App:   "test-app",
		Kind:  kind,
		Scope: scope,
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = "k1"
	tok.Header["typ"] = "messaging+jwt"
	signed, err := tok.SignedString(a.priv)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return signed
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	var payload map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode error JSON %q: %v", rec.Body.String(), err)
	}
	return payload["error"]
}

func parseLogEntry(t *testing.T, raw string) map[string]any {
	t.Helper()
	var entry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(raw)), &entry); err != nil {
		t.Fatalf("parse log JSON %q: %v", raw, err)
	}
	return entry
}

func TestAuthAndPathValidation(t *testing.T) {
	auth := newTestAuth(t)
	api := &API{
		Store: &fakeStore{},
		Auth:  auth.verifier,
	}
	h := api.Handler()

	serviceProvision := auth.token(t, "service", "provisioner-sub", "provision")
	humanAll := auth.token(t, "human", "alice-sub", "provision join send history")
	agentAll := auth.token(t, "agent", "bot-sub", "provision join send history")
	humanSendOnly := auth.token(t, "human", "bob-sub", "send")

	tests := []struct {
		name       string
		method     string
		path       string
		authHeader string
		body       string
		wantStatus int
		wantErr    string
	}{
		{
			name:       "missing_authorization",
			method:     http.MethodPost,
			path:       "/v1/conversations",
			body:       `{}`,
			wantStatus: http.StatusUnauthorized,
			wantErr:    "invalid_credential",
		},
		{
			name:       "bad_auth_scheme",
			method:     http.MethodPost,
			path:       "/v1/conversations",
			authHeader: "Basic dXNlcjpwYXNz",
			body:       `{}`,
			wantStatus: http.StatusUnauthorized,
			wantErr:    "invalid_credential",
		},
		{
			name:       "empty_bearer_token",
			method:     http.MethodPost,
			path:       "/v1/conversations",
			authHeader: "Bearer ",
			body:       `{}`,
			wantStatus: http.StatusUnauthorized,
			wantErr:    "invalid_credential",
		},
		{
			name:       "invalid_jwt",
			method:     http.MethodPost,
			path:       "/v1/conversations",
			authHeader: "Bearer not-a-valid-jwt",
			body:       `{}`,
			wantStatus: http.StatusUnauthorized,
			wantErr:    "invalid_credential",
		},
		{
			name:       "human_cannot_provision_even_with_scope",
			method:     http.MethodPost,
			path:       "/v1/conversations",
			authHeader: "Bearer " + humanAll,
			body:       `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a"}]}`,
			wantStatus: http.StatusForbidden,
			wantErr:    "scope_denied",
		},
		{
			name:       "agent_cannot_provision_even_with_scope",
			method:     http.MethodPost,
			path:       "/v1/conversations",
			authHeader: "Bearer " + agentAll,
			body:       `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a"}]}`,
			wantStatus: http.StatusForbidden,
			wantErr:    "scope_denied",
		},
		{
			name:       "missing_required_scope",
			method:     http.MethodGet,
			path:       "/v1/conversations/" + testRoomID + "/messages",
			authHeader: "Bearer " + humanSendOnly,
			wantStatus: http.StatusForbidden,
			wantErr:    "scope_denied",
		},
		{
			name:       "invalid_uuid_path",
			method:     http.MethodGet,
			path:       "/v1/conversations/not-a-uuid/messages",
			authHeader: "Bearer " + humanAll,
			wantStatus: http.StatusBadRequest,
			wantErr:    "invalid_request",
		},
		{
			name:       "service_can_provision",
			method:     http.MethodPost,
			path:       "/v1/conversations",
			authHeader: "Bearer " + serviceProvision,
			body:       `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a"}]}`,
			wantStatus: http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
			}
			if tc.wantErr != "" {
				if got := decodeError(t, rec); got != tc.wantErr {
					t.Fatalf("error = %q, want %q", got, tc.wantErr)
				}
			}
		})
	}
}

func TestBodyValidation(t *testing.T) {
	auth := newTestAuth(t)
	api := &API{Store: &fakeStore{}, Auth: auth.verifier}
	h := api.Handler()
	tok := auth.token(t, "human", "alice", "send")

	oversized := `{"client_key":"k1","text":"` + strings.Repeat("x", 66000) + `"}`
	cases := []struct {
		name string
		body string
	}{
		{"unknown_field", `{"client_key":"k1","text":"hello","sender":"agent:spoof"}`},
		{"trailing_json_token", `{"client_key":"k1","text":"hello"} {"extra":true}`},
		{"trailing_literal", `{"client_key":"k1","text":"hello"} 123`},
		{"body_over_64kib", oversized},
		{"empty_body", ``},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/messages", strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("error = %q, want invalid_request", got)
			}
		})
	}
}

func TestHistoryQueryValidation(t *testing.T) {
	auth := newTestAuth(t)
	var gotAfter int64
	var gotLimit int
	api := &API{
		Store: &fakeStore{
			historyFn: func(_ context.Context, _, _, _ string, after int64, limit int) ([]storage.Message, error) {
				gotAfter = after
				gotLimit = limit
				return []storage.Message{}, nil
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()
	tok := auth.token(t, "human", "alice", "history")

	validCases := []struct {
		name      string
		query     string
		wantAfter int64
		wantLimit int
	}{
		{"defaults", "", 0, 50},
		{"explicit_valid", "?after=12&limit=25", 12, 25},
		{"bounds", "?after=0&limit=100", 0, 100},
		{"min_limit", "?limit=1", 0, 1},
	}
	for _, tc := range validCases {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/conversations/"+testRoomID+"/messages"+tc.query, nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
			}
			if gotAfter != tc.wantAfter || gotLimit != tc.wantLimit {
				t.Fatalf("Store.History got (after=%d, limit=%d), want (%d, %d)", gotAfter, gotLimit, tc.wantAfter, tc.wantLimit)
			}
		})
	}

	invalidCases := []struct {
		name  string
		query string
	}{
		{"negative_after", "?after=-1"},
		{"non_numeric_after", "?after=abc"},
		{"limit_zero", "?limit=0"},
		{"limit_101", "?limit=101"},
		{"unknown_param", "?cursor=5"},
		{"unknown_with_valid", "?after=0&extra=1"},
		{"duplicate_after", "?after=0&after=1"},
		{"duplicate_limit", "?limit=10&limit=20"},
		{"malformed_escape", "?after=%ZZ"},
	}
	for _, tc := range invalidCases {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/conversations/"+testRoomID+"/messages"+tc.query, nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("error = %q, want invalid_request", got)
			}
		})
	}
}

func TestErrorMappingAndSanitizedLogging(t *testing.T) {
	auth := newTestAuth(t)
	logs := captureLogs(t)

	secretSub := "sensitive-user-subject-98765"
	secretBody := "top-secret-message-content-xyz"
	secretDSN := "postgres://user:secretdbpass@db.internal/messaging"
	tok := auth.token(t, "human", secretSub, "send join history")

	var sendErr error
	api := &API{
		Store: &fakeStore{
			sendFn: func(_ context.Context, _, _, _ string, _ storage.Send) (storage.Message, error) {
				return storage.Message{}, sendErr
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()

	doSend := func(err error) *httptest.ResponseRecorder {
		sendErr = err
		req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/messages",
			strings.NewReader(`{"client_key":"k1","text":"`+secretBody+`"}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 200 ok -> slog.Info without leaking sensitive data
	logs.Reset()
	rec := doSend(nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("ok send -> status=%d body=%s", rec.Code, rec.Body.String())
	}
	okLog := logs.String()
	var okEntry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(okLog)), &okEntry); err != nil {
		t.Fatalf("parse ok log JSON %q: %v", okLog, err)
	}
	if okEntry["level"] != "INFO" || okEntry["operation"] != "send" || okEntry["outcome"] != "ok" || okEntry["status"] != float64(http.StatusOK) {
		t.Fatalf("unexpected ok log entry: %+v", okEntry)
	}
	if _, ok := okEntry["duration_ms"]; !ok {
		t.Fatalf("missing duration_ms in ok log entry: %+v", okEntry)
	}

	// 409 ErrConflict
	rec = doSend(storage.ErrConflict)
	if rec.Code != http.StatusConflict || decodeError(t, rec) != "key_conflict" {
		t.Fatalf("ErrConflict -> status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 404 ErrHidden
	rec = doSend(storage.ErrHidden)
	if rec.Code != http.StatusNotFound || decodeError(t, rec) != "unavailable" {
		t.Fatalf("ErrHidden -> status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 503 context.DeadlineExceeded -> category=timeout
	logs.Reset()
	rec = doSend(context.DeadlineExceeded)
	if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "storage_unavailable" {
		t.Fatalf("DeadlineExceeded -> status=%d body=%s", rec.Code, rec.Body.String())
	}
	timeoutLog := logs.String()
	var timeoutEntry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(timeoutLog)), &timeoutEntry); err != nil {
		t.Fatalf("parse timeout log JSON %q: %v", timeoutLog, err)
	}
	if timeoutEntry["category"] != "timeout" || timeoutEntry["operation"] != "send" || timeoutEntry["outcome"] != "storage_unavailable" {
		t.Fatalf("unexpected timeout log entry: %+v", timeoutEntry)
	}
	if _, ok := timeoutEntry["duration_ms"]; !ok {
		t.Fatalf("missing duration_ms in log entry: %+v", timeoutEntry)
	}

	// 503 context.Canceled -> category=canceled
	logs.Reset()
	rec = doSend(context.Canceled)
	if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "storage_unavailable" {
		t.Fatalf("Canceled -> status=%d body=%s", rec.Code, rec.Body.String())
	}
	canceledLog := logs.String()
	var canceledEntry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(canceledLog)), &canceledEntry); err != nil {
		t.Fatalf("parse canceled log JSON %q: %v", canceledLog, err)
	}
	if canceledEntry["category"] != "canceled" || canceledEntry["level"] != "ERROR" {
		t.Fatalf("unexpected canceled log entry: %+v", canceledEntry)
	}

	// 503 *pq.Error -> category=sqlstate_23505 + allowlisted sqlstate/table/constraint (never Message/Detail!)
	logs.Reset()
	pqMsg := "duplicate key violates constraint containing " + secretDSN
	pqDetail := "Key (conversation)=(" + testRoomID + ") already exists for " + secretSub
	rec = doSend(&pq.Error{
		Code:       "23505",
		Table:      "outbox",
		Constraint: "outbox_app_conversation_seq_event_type_key",
		Message:    pqMsg,
		Detail:     pqDetail,
	})
	if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "storage_unavailable" {
		t.Fatalf("pq.Error -> status=%d body=%s", rec.Code, rec.Body.String())
	}
	pqLog := logs.String()
	var pqEntry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(pqLog)), &pqEntry); err != nil {
		t.Fatalf("parse pq log JSON %q: %v", pqLog, err)
	}
	if pqEntry["category"] != "sqlstate_23505" || pqEntry["level"] != "ERROR" ||
		pqEntry["sqlstate"] != "23505" || pqEntry["table"] != "outbox" ||
		pqEntry["constraint"] != "outbox_app_conversation_seq_event_type_key" {
		t.Fatalf("unexpected pq log entry: %+v", pqEntry)
	}

	// 503 *pq.Error with only Code -> emits sqlstate and omits empty table/constraint
	logs.Reset()
	rec = doSend(&pq.Error{
		Code:    "53300",
		Message: "too many connections for " + secretDSN,
		Detail:  "secret body " + secretBody,
	})
	if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "storage_unavailable" {
		t.Fatalf("pq.Error code-only -> status=%d body=%s", rec.Code, rec.Body.String())
	}
	pqCodeOnlyLog := logs.String()
	var pqCodeOnlyEntry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(pqCodeOnlyLog)), &pqCodeOnlyEntry); err != nil {
		t.Fatalf("parse pq code-only log JSON %q: %v", pqCodeOnlyLog, err)
	}
	if pqCodeOnlyEntry["category"] != "sqlstate_53300" || pqCodeOnlyEntry["sqlstate"] != "53300" {
		t.Fatalf("unexpected pq code-only log entry: %+v", pqCodeOnlyEntry)
	}
	for _, absent := range []string{"table", "constraint"} {
		if _, exists := pqCodeOnlyEntry[absent]; exists {
			t.Fatalf("expected empty field %q omitted from log entry: %+v", absent, pqCodeOnlyEntry)
		}
	}

	// 503 generic error -> category=storage_error
	logs.Reset()
	rec = doSend(errors.New("raw error containing " + secretDSN))
	if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "storage_unavailable" {
		t.Fatalf("generic error -> status=%d body=%s", rec.Code, rec.Body.String())
	}
	genericLog := logs.String()
	var genericEntry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(genericLog)), &genericEntry); err != nil {
		t.Fatalf("parse generic log JSON %q: %v", genericLog, err)
	}
	if genericEntry["category"] != "storage_error" || genericEntry["level"] != "ERROR" {
		t.Fatalf("unexpected generic log entry: %+v", genericEntry)
	}
	for _, absent := range []string{"sqlstate", "table", "constraint"} {
		if _, exists := genericEntry[absent]; exists {
			t.Fatalf("expected %q omitted for generic storage error: %+v", absent, genericEntry)
		}
	}

	// Assert sensitive values and pq.Error Message/Detail NEVER appear in logs.
	combined := strings.Join([]string{okLog, timeoutLog, canceledLog, pqLog, pqCodeOnlyLog, genericLog}, "\n")
	for _, sensitive := range []string{tok, secretSub, secretBody, testRoomID, secretDSN, "secretdbpass", pqMsg, pqDetail, "too many connections"} {
		if strings.Contains(combined, sensitive) {
			t.Fatalf("log output leaked sensitive value %q: %s", sensitive, combined)
		}
	}
}

func TestJSON404And405Responses(t *testing.T) {
	auth := newTestAuth(t)
	api := &API{Store: &fakeStore{}, Auth: auth.verifier}
	h := api.Handler()

	t.Run("unmatched_route_404_json", func(t *testing.T) {
		for _, path := range []string{"/does-not-exist", "/v1/unknown", "/v1/conversations/" + testRoomID + "/other"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("%s: status = %d, want 404", path, rec.Code)
			}
			if got := decodeError(t, rec); got != "unavailable" {
				t.Fatalf("%s: error = %q, want unavailable", path, got)
			}
		}
	})

	t.Run("wrong_method_405_json_with_allow", func(t *testing.T) {
		cases := []struct {
			method       string
			path         string
			wantAllowSub string
		}{
			{http.MethodDelete, "/v1/conversations", "POST"},
			{http.MethodGet, "/v1/conversations", "POST"},
			{http.MethodDelete, "/v1/conversations/" + testRoomID + "/messages", "POST"},
			{http.MethodGet, "/v1/conversations/" + testRoomID + "/join", "POST"},
			{http.MethodPost, "/healthz", "GET"},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("%s %s: status = %d, want 405", tc.method, tc.path, rec.Code)
			}
			if got := decodeError(t, rec); got != "method_not_allowed" {
				t.Fatalf("%s %s: error = %q, want method_not_allowed", tc.method, tc.path, got)
			}
			allow := rec.Header().Get("Allow")
			if allow == "" || !strings.Contains(allow, tc.wantAllowSub) {
				t.Fatalf("%s %s: Allow header = %q, want containing %q", tc.method, tc.path, allow, tc.wantAllowSub)
			}
		}
	})

	t.Run("valid_join_still_works", func(t *testing.T) {
		tok := auth.token(t, "human", "alice", "join")
		req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/join", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("join status = %d, want 204", rec.Code)
		}
	})
}

func TestOperationalEndpointsAndMetrics(t *testing.T) {
	auth := newTestAuth(t)
	var readyErr error
	api := &API{
		Store: &fakeStore{
			sendFn: func(_ context.Context, _, _, _ string, _ storage.Send) (storage.Message, error) {
				return storage.Message{}, context.DeadlineExceeded
			},
		},
		ReadyCheck: func(_ context.Context) error { return readyErr },
		Auth:       auth.verifier,
		DBStats: func() sql.DBStats {
			return sql.DBStats{
				MaxOpenConnections: 16, OpenConnections: 4, InUse: 1, Idle: 3,
				WaitCount: 2, WaitDuration: 1500 * time.Millisecond,
				MaxIdleClosed: 1, MaxIdleTimeClosed: 2, MaxLifetimeClosed: 3,
			}
		},
	}
	h := api.Handler()

	// /healthz returns 200 even when ReadyCheck fails.
	readyErr = errors.New("db down")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", rec.Code)
	}

	// /readyz returns 503 when ReadyCheck fails.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "unready" {
		t.Fatalf("/readyz failing -> status=%d body=%s", rec.Code, rec.Body.String())
	}

	// /readyz returns 200 when ReadyCheck succeeds.
	readyErr = nil
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/readyz ready -> status=%d body=%s", rec.Code, rec.Body.String())
	}

	// /readyz returns 503 when ReadyCheck is nil.
	nilReadyAPI := &API{Store: &fakeStore{}, Auth: auth.verifier}
	rec = httptest.NewRecorder()
	nilReadyAPI.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "unready" {
		t.Fatalf("/readyz nil ReadyCheck -> status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Drive one auth failure (401), one client error (405), and one storage error (503) to verify counters.
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/conversations", strings.NewReader(`{}`)))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodDelete, "/v1/conversations", nil))
	sendToken := auth.token(t, "human", "alice", "send")
	sendReq := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/messages",
		strings.NewReader(`{"client_key":"k1","text":"hello"}`))
	sendReq.Header.Set("Authorization", "Bearer "+sendToken)
	h.ServeHTTP(httptest.NewRecorder(), sendReq)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"# HELP messaging_requests_total ",
		"# TYPE messaging_requests_total counter",
		"messaging_requests_total 3\n",
		"# HELP messaging_storage_errors_total ",
		"# TYPE messaging_storage_errors_total counter",
		"messaging_storage_errors_total 1\n",
		"# HELP messaging_auth_failures_total ",
		"# TYPE messaging_auth_failures_total counter",
		"messaging_auth_failures_total 1\n",
		"# HELP messaging_client_errors_total ",
		"# TYPE messaging_client_errors_total counter",
		"messaging_client_errors_total 1\n",
		"# HELP messaging_api_requests_total ",
		"# TYPE messaging_api_requests_total counter",
		`messaging_api_requests_total{route="provision",status="4xx"} 1`,
		`messaging_api_requests_total{route="method_not_allowed",status="4xx"} 1`,
		`messaging_api_requests_total{route="send",status="5xx"} 1`,
		`messaging_api_requests_total{route="send",status="2xx"} 0`,
		"# HELP messaging_api_request_duration_seconds ",
		"# TYPE messaging_api_request_duration_seconds histogram",
		`messaging_api_request_duration_seconds_bucket{route="send",le="+Inf"} 1`,
		`messaging_api_request_duration_seconds_count{route="send"} 1`,
		`messaging_api_request_duration_seconds_count{route="history"} 0`,
		`messaging_api_request_duration_seconds_count{route="other"} 2`,
		`messaging_api_request_duration_seconds_sum{route="send"}`,
		"# TYPE messaging_db_pool_max_open_connections gauge",
		`messaging_db_pool_max_open_connections{role="api"} 16`,
		`messaging_db_pool_open_connections{role="api"} 4`,
		`messaging_db_pool_in_use_connections{role="api"} 1`,
		`messaging_db_pool_idle_connections{role="api"} 3`,
		`messaging_db_pool_wait_total{role="api"} 2`,
		`messaging_db_pool_wait_seconds_total{role="api"} 1.5`,
		`messaging_db_pool_max_idle_closed_total{role="api"} 1`,
		`messaging_db_pool_max_idle_time_closed_total{role="api"} 2`,
		`messaging_db_pool_max_lifetime_closed_total{role="api"} 3`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
	for _, secret := range []string{sendToken, testRoomID, "Bearer"} {
		if strings.Contains(body, secret) {
			t.Fatalf("/metrics leaked %q:\n%s", secret, body)
		}
	}
}

func TestAPIRouteMetricsDistinguishSendAndHistory(t *testing.T) {
	auth := newTestAuth(t)
	const secretText = "route-metric-secret-body"
	api := &API{
		Store: &fakeStore{
			sendFn: func(_ context.Context, _, _, _ string, _ storage.Send) (storage.Message, error) {
				return storage.Message{}, nil
			},
			historyFn: func(_ context.Context, _, _, _ string, _ int64, _ int) ([]storage.Message, error) {
				return nil, nil
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()
	tok := auth.token(t, "human", "alice", "send history")

	if rec := serve(t, h, http.MethodPost, "/v1/conversations/"+testRoomID+"/messages", tok,
		`{"client_key":"k1","text":"`+secretText+`"}`); rec.Code != http.StatusOK {
		t.Fatalf("send status = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodGet, "/v1/conversations/"+testRoomID+"/messages", tok, ""); rec.Code != http.StatusOK {
		t.Fatalf("history status = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodGet, "/v1/unknown/"+testRoomID, tok, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("not found status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodDelete, "/v1/conversations/"+testRoomID+"/messages", tok, ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("method not allowed status = %d", rec.Code)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`messaging_api_requests_total{route="send",status="2xx"} 1`,
		`messaging_api_requests_total{route="history",status="2xx"} 1`,
		`messaging_api_requests_total{route="not_found",status="4xx"} 1`,
		`messaging_api_requests_total{route="method_not_allowed",status="4xx"} 1`,
		`messaging_api_requests_total{route="provision",status="2xx"} 0`,
		`messaging_api_request_duration_seconds_count{route="send"} 1`,
		`messaging_api_request_duration_seconds_count{route="history"} 1`,
		`messaging_api_request_duration_seconds_count{route="other"} 2`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
	for _, secret := range []string{tok, testRoomID, secretText} {
		if strings.Contains(body, secret) {
			t.Fatalf("/metrics leaked %q:\n%s", secret, body)
		}
	}
}

func TestMemberLifecycleAuthMatrix(t *testing.T) {
	auth := newTestAuth(t)

	t.Run("human_and_agent_members_write_denied_before_uuid_and_body", func(t *testing.T) {
		for _, kind := range []string{"human", "agent"} {
			storeCalled := false
			api := &API{
				Store: &fakeStore{
					removeMemberFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
						storeCalled = true
						return nil
					},
				},
				Auth: auth.verifier,
			}
			h := api.Handler()
			tok := auth.token(t, kind, "sub-"+kind, "members:write")
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/not-a-uuid/members/remove",
				strings.NewReader(`{"kind":"human","sub":"x"}`))
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("%s: status=%d want 403 (body=%s)", kind, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "scope_denied" {
				t.Fatalf("%s: error=%q want scope_denied", kind, got)
			}
			if storeCalled {
				t.Fatalf("%s: store invoked despite scope denial", kind)
			}
		}
	})

	t.Run("service_without_members_write_denied_on_remove_and_role", func(t *testing.T) {
		storeCalled := false
		api := &API{
			Store: &fakeStore{
				removeMemberFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
					storeCalled = true
					return nil
				},
				setMemberRoleFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string) error {
					storeCalled = true
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		for _, scope := range []string{"provision", "send history"} {
			tok := auth.token(t, "service", "svc", scope)
			for _, path := range []string{"members/remove", "members/role"} {
				req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/"+path,
					strings.NewReader(`{"kind":"human","sub":"x","role":"member"}`))
				req.Header.Set("Authorization", "Bearer "+tok)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusForbidden {
					t.Fatalf("scope=%q %s: status=%d want 403 (body=%s)", scope, path, rec.Code, rec.Body.String())
				}
				if got := decodeError(t, rec); got != "scope_denied" {
					t.Fatalf("scope=%q %s: error=%q want scope_denied", scope, path, got)
				}
			}
		}
		if storeCalled {
			t.Fatalf("store invoked despite scope denial")
		}
	})

	t.Run("member_without_leave_denied_on_leave", func(t *testing.T) {
		storeCalled := false
		api := &API{
			Store: &fakeStore{
				leaveFn: func(_ context.Context, _, _, _ string) error {
					storeCalled = true
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		tok := auth.token(t, "human", "alice", "join send history")
		req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/leave", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status=%d want 403 (body=%s)", rec.Code, rec.Body.String())
		}
		if got := decodeError(t, rec); got != "scope_denied" {
			t.Fatalf("error=%q want scope_denied", got)
		}
		if storeCalled {
			t.Fatalf("store invoked despite scope denial")
		}
	})

	t.Run("leave_succeeds_with_exact_principal_id", func(t *testing.T) {
		for _, tc := range []struct{ kind, sub string }{
			{"human", "alice"},
			{"agent", "bot-1"},
			{"service", "svc-1"},
		} {
			var gotWho string
			api := &API{
				Store: &fakeStore{
					leaveFn: func(_ context.Context, _, _, who string) error {
						gotWho = who
						return nil
					},
				},
				Auth: auth.verifier,
			}
			h := api.Handler()
			tok := auth.token(t, tc.kind, tc.sub, "leave")
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/leave", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("%s:%s: status=%d want 204 (body=%s)", tc.kind, tc.sub, rec.Code, rec.Body.String())
			}
			if want := tc.kind + ":" + tc.sub; gotWho != want {
				t.Fatalf("%s:%s: Store.Leave who=%q want %q", tc.kind, tc.sub, gotWho, want)
			}
		}
	})

	t.Run("service_members_write_succeeds_remove_and_set_role", func(t *testing.T) {
		var gotTarget identity.Principal
		var gotRole string
		api := &API{
			Store: &fakeStore{
				removeMemberFn: func(_ context.Context, _, _ string, target identity.Principal) error {
					gotTarget = target
					return nil
				},
				setMemberRoleFn: func(_ context.Context, _, _ string, target identity.Principal, role string) error {
					gotTarget = target
					gotRole = role
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		tok := auth.token(t, "service", "svc-admin", "members:write")

		req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/members/remove",
			strings.NewReader(`{"kind":"agent","sub":"bot-9"}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("remove: status=%d want 204 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotTarget != (identity.Principal{Kind: "agent", Subject: "bot-9"}) {
			t.Fatalf("remove target=%+v want agent:bot-9", gotTarget)
		}

		req = httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/members/role",
			strings.NewReader(`{"kind":"human","sub":"alice","role":"manager"}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("set role: status=%d want 204 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotTarget != (identity.Principal{Kind: "human", Subject: "alice"}) || gotRole != "manager" {
			t.Fatalf("set role target=%+v role=%q want human:alice manager", gotTarget, gotRole)
		}
	})
}

func TestMemberLifecycleBodyValidation(t *testing.T) {
	auth := newTestAuth(t)
	leaveTok := auth.token(t, "human", "alice", "leave")
	svcTok := auth.token(t, "service", "svc", "members:write")

	t.Run("leave_rejects_nonempty_body", func(t *testing.T) {
		storeCalled := false
		api := &API{
			Store: &fakeStore{
				leaveFn: func(_ context.Context, _, _, _ string) error {
					storeCalled = true
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		for _, body := range []string{`{}`, `{"kind":"human","sub":"x"}`, `" "`, ` `} {
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/leave", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+leaveTok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q: status=%d want 400 (body=%s)", body, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("body %q: error=%q want invalid_request", body, got)
			}
		}
		if storeCalled {
			t.Fatalf("store invoked despite non-empty leave body")
		}
	})

	t.Run("remove_accepts_dot_and_dotdot_subjects", func(t *testing.T) {
		api := &API{Store: &fakeStore{}, Auth: auth.verifier}
		h := api.Handler()
		for _, sub := range []string{".", ".."} {
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/members/remove",
				strings.NewReader(`{"kind":"human","sub":"`+sub+`"}`))
			req.Header.Set("Authorization", "Bearer "+svcTok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("sub %q: status=%d want 204 (body=%s)", sub, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("remove_rejects_invalid_bodies", func(t *testing.T) {
		storeCalled := false
		api := &API{
			Store: &fakeStore{
				removeMemberFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
					storeCalled = true
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		oversized := `{"kind":"human","sub":"` + strings.Repeat("x", 66000) + `"}`
		cases := []string{
			`{"kind":"human","sub":"x","extra":1}`,   // unknown field
			`{"kind":"human"}`,                       // missing sub
			`{}`,                                     // missing kind+sub
			`{"kind":"alien","sub":"x"}`,             // invalid kind
			`{"kind":"human","sub":""}`,              // invalid sub (empty)
			`{"kind":"human","sub":"x y"}`,           // invalid sub (space)
			`{"kind":"human","sub":"x"} {"extra":1}`, // trailing JSON
			``,                                       // empty body
			oversized,                                // >64KiB
		}
		for _, body := range cases {
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/members/remove", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+svcTok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q: status=%d want 400 (body=%s)", body, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("body %q: error=%q want invalid_request", body, got)
			}
		}
		if storeCalled {
			t.Fatalf("store invoked despite invalid remove body")
		}
	})

	t.Run("role_rejects_invalid_bodies", func(t *testing.T) {
		storeCalled := false
		api := &API{
			Store: &fakeStore{
				setMemberRoleFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string) error {
					storeCalled = true
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		cases := []string{
			`{"kind":"human","sub":"x","role":""}`,                 // empty role
			`{"kind":"human","sub":"x","role":"admin"}`,            // invalid role
			`{"kind":"human","sub":"x","role":"member","extra":1}`, // unknown field
			`{"kind":"alien","sub":"x","role":"member"}`,           // invalid principal kind
			`{"kind":"human","role":"member"}`,                     // missing sub
		}
		for _, body := range cases {
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/members/role", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+svcTok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q: status=%d want 400 (body=%s)", body, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("body %q: error=%q want invalid_request", body, got)
			}
		}
		if storeCalled {
			t.Fatalf("store invoked despite invalid role body")
		}
	})

	t.Run("invalid_uuid_returns_400_before_store", func(t *testing.T) {
		storeCalled := false
		api := &API{
			Store: &fakeStore{
				leaveFn: func(_ context.Context, _, _, _ string) error {
					storeCalled = true
					return nil
				},
				removeMemberFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
					storeCalled = true
					return nil
				},
				setMemberRoleFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string) error {
					storeCalled = true
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		requests := []struct {
			method, path, body, tok string
		}{
			{http.MethodPost, "/v1/conversations/not-a-uuid/leave", "", leaveTok},
			{http.MethodPost, "/v1/conversations/not-a-uuid/members/remove", `{"kind":"human","sub":"x"}`, svcTok},
			{http.MethodPost, "/v1/conversations/not-a-uuid/members/role", `{"kind":"human","sub":"x","role":"member"}`, svcTok},
		}
		for _, tc := range requests {
			var r *http.Request
			if tc.body == "" {
				r = httptest.NewRequest(tc.method, tc.path, nil)
			} else {
				r = httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			}
			r.Header.Set("Authorization", "Bearer "+tc.tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status=%d want 400 (body=%s)", tc.path, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("%s: error=%q want invalid_request", tc.path, got)
			}
		}
		if storeCalled {
			t.Fatalf("store invoked despite invalid UUID")
		}
	})
}

func TestMemberLifecycleErrorMappingAndLogging(t *testing.T) {
	auth := newTestAuth(t)
	logs := captureLogs(t)

	callerSub := "sensitive-caller-subject-777"
	targetSub := "sensitive-target-subject-888"
	secretBody := "top-secret-body-999"

	leaveTok := auth.token(t, "human", callerSub, "leave")
	svcTok := auth.token(t, "service", "svc-admin", "members:write")

	var leaveErr, removeErr, setRoleErr error
	api := &API{
		Store: &fakeStore{
			leaveFn: func(_ context.Context, _, _, _ string) error { return leaveErr },
			removeMemberFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
				return removeErr
			},
			setMemberRoleFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string) error {
				return setRoleErr
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()

	type route struct {
		name, path, tok, body string
		setErr                func(error)
	}
	routes := []route{
		{"leave", "/v1/conversations/" + testRoomID + "/leave", leaveTok, "", func(e error) { leaveErr = e }},
		{"remove_member", "/v1/conversations/" + testRoomID + "/members/remove", svcTok,
			`{"kind":"human","sub":"` + targetSub + `"}`, func(e error) { removeErr = e }},
		{"set_member_role", "/v1/conversations/" + testRoomID + "/members/role", svcTok,
			`{"kind":"human","sub":"` + targetSub + `","role":"manager"}`, func(e error) { setRoleErr = e }},
	}

	do := func(rr route, err error) (*httptest.ResponseRecorder, string) {
		rr.setErr(err)
		var r *http.Request
		if rr.body == "" {
			r = httptest.NewRequest(http.MethodPost, rr.path, nil)
		} else {
			r = httptest.NewRequest(http.MethodPost, rr.path, strings.NewReader(rr.body))
		}
		r.Header.Set("Authorization", "Bearer "+rr.tok)
		rec := httptest.NewRecorder()
		logs.Reset()
		h.ServeHTTP(rec, r)
		return rec, logs.String()
	}

	var combined strings.Builder

	// ErrLastManager -> 409 last_manager on each route.
	for _, rr := range routes {
		rec, raw := do(rr, storage.ErrLastManager)
		combined.WriteString(raw)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s: ErrLastManager status=%d want 409 (body=%s)", rr.name, rec.Code, rec.Body.String())
		}
		if got := decodeError(t, rec); got != "last_manager" {
			t.Fatalf("%s: ErrLastManager error=%q want last_manager", rr.name, got)
		}
		entry := parseLogEntry(t, raw)
		if entry["level"] != "INFO" || entry["operation"] != rr.name ||
			entry["status"] != float64(http.StatusConflict) || entry["outcome"] != "last_manager" {
			t.Fatalf("%s: unexpected last_manager log entry: %+v", rr.name, entry)
		}
		if _, ok := entry["duration_ms"]; !ok {
			t.Fatalf("%s: missing duration_ms in log entry: %+v", rr.name, entry)
		}
	}

	// Three last_manager client errors have been recorded; nothing else yet.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "messaging_client_errors_total 3\n") {
		t.Fatalf("metrics missing client_errors_total 3:\n%s", rec.Body.String())
	}

	// ErrHidden -> 404, ErrInvalid -> 400, generic -> 503 on each route.
	for _, rr := range routes {
		rec, raw := do(rr, storage.ErrHidden)
		combined.WriteString(raw)
		if rec.Code != http.StatusNotFound || decodeError(t, rec) != "unavailable" {
			t.Fatalf("%s: ErrHidden -> status=%d body=%s", rr.name, rec.Code, rec.Body.String())
		}
		rec, raw = do(rr, storage.ErrInvalid)
		combined.WriteString(raw)
		if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
			t.Fatalf("%s: ErrInvalid -> status=%d body=%s", rr.name, rec.Code, rec.Body.String())
		}
		rec, raw = do(rr, errors.New("raw db error containing "+secretBody))
		combined.WriteString(raw)
		if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "storage_unavailable" {
			t.Fatalf("%s: 503 -> status=%d body=%s", rr.name, rec.Code, rec.Body.String())
		}
	}

	// Sanitized logging: zero tokens, caller/target subjects, room ids, or bodies.
	for _, sensitive := range []string{leaveTok, svcTok, callerSub, targetSub, testRoomID, secretBody} {
		if strings.Contains(combined.String(), sensitive) {
			t.Fatalf("logs leaked sensitive value %q:\n%s", sensitive, combined.String())
		}
	}
}

func TestMemberLifecycleWrongMethods(t *testing.T) {
	auth := newTestAuth(t)
	api := &API{Store: &fakeStore{}, Auth: auth.verifier}
	h := api.Handler()

	paths := []string{
		"/v1/conversations/" + testRoomID + "/leave",
		"/v1/conversations/" + testRoomID + "/members/remove",
		"/v1/conversations/" + testRoomID + "/members/role",
	}
	for _, path := range paths {
		for _, method := range []string{http.MethodGet, http.MethodDelete, http.MethodPut} {
			req := httptest.NewRequest(method, path, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("%s %s: status=%d want 405 (body=%s)", method, path, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "method_not_allowed" {
				t.Fatalf("%s %s: error=%q want method_not_allowed", method, path, got)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("%s %s: Cache-Control=%q want no-store", method, path, got)
			}
			allow := rec.Header().Get("Allow")
			if allow != http.MethodPost {
				t.Fatalf("%s %s: Allow header=%q want POST", method, path, allow)
			}
		}
	}
}

func TestNilStoreValidatesBeforeStorageError(t *testing.T) {
	auth := newTestAuth(t)
	api := &API{Store: nil, Auth: auth.verifier}
	h := api.Handler()

	leaveTok := auth.token(t, "human", "alice", "leave")
	svcTok := auth.token(t, "service", "admin", "provision members:write")
	sendTok := auth.token(t, "human", "alice", "send history")

	invalidCases := []struct {
		name, method, path, tok, body string
	}{
		{"leave_nonempty", http.MethodPost, "/v1/conversations/" + testRoomID + "/leave", leaveTok, `{}`},
		{"remove_malformed", http.MethodPost, "/v1/conversations/" + testRoomID + "/members/remove", svcTok, `{"kind":"human","sub":""}`},
		{"role_malformed", http.MethodPost, "/v1/conversations/" + testRoomID + "/members/role", svcTok, `{"kind":"human","sub":"a","role":"owner"}`},
		{"provision_invalid", http.MethodPost, "/v1/conversations", svcTok, `{"kind":"direct","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a","role":""},{"kind":"agent","sub":"a"}]}`},
		{"send_invalid", http.MethodPost, "/v1/conversations/" + testRoomID + "/messages", sendTok, `{"client_key":"k1","text":"   "}`},
		{"history_invalid_query", http.MethodGet, "/v1/conversations/" + testRoomID + "/messages?limit=0", sendTok, ""},
	}
	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+tc.tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
				t.Fatalf("%s: got status=%d body=%s, want 400 invalid_request", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
	// None of the invalid inputs above may increment messaging_storage_errors_total.
	metricsRec := httptest.NewRecorder()
	h.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(metricsRec.Body.String(), "messaging_storage_errors_total 0\n") {
		t.Fatalf("invalid bodies incremented storage_errors_total:\n%s", metricsRec.Body.String())
	}

	validCases := []struct {
		name, method, path, tok, body string
	}{
		{"leave_valid", http.MethodPost, "/v1/conversations/" + testRoomID + "/leave", leaveTok, ""},
		{"remove_valid", http.MethodPost, "/v1/conversations/" + testRoomID + "/members/remove", svcTok, `{"kind":"human","sub":"a"}`},
		{"role_valid", http.MethodPost, "/v1/conversations/" + testRoomID + "/members/role", svcTok, `{"kind":"human","sub":"a","role":"manager"}`},
		{"provision_valid", http.MethodPost, "/v1/conversations", svcTok, `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a"}]}`},
		{"send_valid", http.MethodPost, "/v1/conversations/" + testRoomID + "/messages", sendTok, `{"client_key":"k1","text":"hello"}`},
		{"history_valid", http.MethodGet, "/v1/conversations/" + testRoomID + "/messages", sendTok, ""},
	}
	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+tc.tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "storage_unavailable" {
				t.Fatalf("%s: got status=%d body=%s, want 503 storage_unavailable", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestStrictJSONKeysContentTypeAndRolePresence(t *testing.T) {
	auth := newTestAuth(t)
	called := false
	api := &API{
		Store: &fakeStore{
			createFn: func(_ context.Context, _, _ string, _ storage.Conversation) (string, error) {
				called = true
				return testRoomID, nil
			},
			removeMemberFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
				called = true
				return nil
			},
			setMemberRoleFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string) error {
				called = true
				return nil
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()
	svcTok := auth.token(t, "service", "admin", "provision members:write")

	badCases := []struct {
		name, path, contentType, body string
	}{
		{"remove_uppercase_SUB", "/v1/conversations/" + testRoomID + "/members/remove", "application/json", `{"kind":"human","SUB":"a"}`},
		{"remove_case_variant_overwrite", "/v1/conversations/" + testRoomID + "/members/remove", "application/json", `{"kind":"human","sub":"safe","SUB":"victim"}`},
		{"remove_duplicate_key", "/v1/conversations/" + testRoomID + "/members/remove", "application/json", `{"kind":"human","sub":"a","sub":"b"}`},
		{"remove_null_sub", "/v1/conversations/" + testRoomID + "/members/remove", "application/json", `{"kind":"human","sub":null}`},
		{"remove_text_plain", "/v1/conversations/" + testRoomID + "/members/remove", "text/plain", `{"kind":"human","sub":"a"}`},
		{"role_uppercase_ROLE", "/v1/conversations/" + testRoomID + "/members/role", "application/json", `{"kind":"human","sub":"a","ROLE":"manager"}`},
		{"role_duplicate_role", "/v1/conversations/" + testRoomID + "/members/role", "application/json", `{"kind":"human","sub":"a","role":"member","role":"manager"}`},
		{"role_text_plain", "/v1/conversations/" + testRoomID + "/members/role", "text/plain", `{"kind":"human","sub":"a","role":"manager"}`},
		{"direct_explicit_empty_role", "/v1/conversations", "application/json", `{"kind":"direct","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a","role":""},{"kind":"agent","sub":"a"}]}`},
		{"direct_explicit_null_role", "/v1/conversations", "application/json", `{"kind":"direct","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a","role":null},{"kind":"agent","sub":"a"}]}`},
		{"direct_explicit_member_role", "/v1/conversations", "application/json", `{"kind":"direct","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a","role":"member"},{"kind":"agent","sub":"a"}]}`},
		{"group_explicit_empty_role", "/v1/conversations", "application/json", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a","role":""}]}`},
		{"group_explicit_null_role", "/v1/conversations", "application/json", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a","role":null}]}`},
		{"group_uppercase_member_key", "/v1/conversations", "application/json", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","SUB":"a"}]}`},
		{"group_nested_duplicate_member_key", "/v1/conversations", "application/json", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"a","sub":"b"}]}`},
		{"remove_trailing_json_token", "/v1/conversations/" + testRoomID + "/members/remove", "application/json", `{"kind":"human","sub":"a"}{"extra":true}`},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			called = false
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+svcTok)
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
				t.Fatalf("%s: status=%d body=%s, want 400 invalid_request", tc.name, rec.Code, rec.Body.String())
			}
			if called {
				t.Fatalf("%s: store must not be called on rejected payload", tc.name)
			}
		})
	}

	// application/json with charset parameter must still succeed.
	called = false
	req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/members/remove", strings.NewReader(`{"kind":"human","sub":"a"}`))
	req.Header.Set("Authorization", "Bearer "+svcTok)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || !called {
		t.Fatalf("application/json; charset=utf-8: status=%d called=%v, want 204 true", rec.Code, called)
	}
}

func TestLeaveHTTP11FramingAndKeepAliveReuse(t *testing.T) {
	auth := newTestAuth(t)
	api := &API{Store: &fakeStore{}, Auth: auth.verifier}
	srv := httptest.NewServer(api.Handler())
	defer srv.Close()

	tok := auth.token(t, "human", "alice", "leave")
	client := srv.Client()
	url := srv.URL + "/v1/conversations/" + testRoomID + "/leave"

	// 1) Fixed-length empty body -> 204, followed by a second request reusing the same TCP connection.
	reused := false
	for i := range 2 {
		req, err := http.NewRequest(http.MethodPost, url, http.NoBody)
		if err != nil {
			t.Fatalf("new request %d: %v", i, err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if i == 1 {
			req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
			}))
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("empty fixed-length leave %d: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("empty fixed-length leave %d: status=%d want 204", i, resp.StatusCode)
		}
	}
	if !reused {
		t.Fatal("expected HTTP/1.1 keep-alive connection reuse after empty /leave")
	}

	// 2) Empty chunked body (unknown ContentLength = -1, EOF immediately) -> 204.
	chunkedEmpty := io.NopCloser(bytes.NewReader(nil))
	req, err := http.NewRequest(http.MethodPost, url, chunkedEmpty)
	if err != nil {
		t.Fatalf("new chunked request: %v", err)
	}
	req.ContentLength = -1
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("empty chunked leave: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("empty chunked leave: status=%d want 204", resp.StatusCode)
	}

	// 3) Large non-empty body -> 400 invalid_request.
	largeReq, err := http.NewRequest(http.MethodPost, url, strings.NewReader(strings.Repeat("x", 128*1024)))
	if err != nil {
		t.Fatalf("new large request: %v", err)
	}
	largeReq.Header.Set("Authorization", "Bearer "+tok)
	resp, err = client.Do(largeReq)
	if err != nil {
		t.Fatalf("large body leave: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "invalid_request") {
		t.Fatalf("large body leave: status=%d body=%s, want 400 invalid_request", resp.StatusCode, string(body))
	}
}

func serve(t *testing.T, h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body == "" {
		r = httptest.NewRequest(method, path, nil)
	} else {
		r = httptest.NewRequest(method, path, strings.NewReader(body))
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func expectAPIError(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, status, rec.Body.String())
	}
	if got := decodeError(t, rec); got != code {
		t.Fatalf("error = %q, want %q", got, code)
	}
}

func decodeObject(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
		t.Fatalf("decode JSON %q: %v", rec.Body.String(), err)
	}
	return obj
}

const groupBody = `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}]}`

func TestProvisionClientKeyAndCreator(t *testing.T) {
	auth := newTestAuth(t)
	svcTok := auth.token(t, "service", "svc-admin", "provision")

	var calls int
	var gotApp, gotCreator string
	var gotConversation storage.Conversation
	api := &API{
		Store: &fakeStore{
			createFn: func(_ context.Context, app, creator string, c storage.Conversation) (string, error) {
				calls++
				gotApp, gotCreator, gotConversation = app, creator, c
				return testRoomID, nil
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()

	valid := []struct {
		name    string
		body    string
		wantKey *string
	}{
		{
			name: "omitted",
			body: groupBody,
		},
		{
			name:    "valid_key",
			body:    `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":"k-1_2.3"}`,
			wantKey: func() *string { v := "k-1_2.3"; return &v }(),
		},
	}
	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			calls = 0
			rec := serve(t, h, http.MethodPost, "/v1/conversations", svcTok, tc.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
			}
			payload := decodeObject(t, rec)
			if payload["id"] != testRoomID {
				t.Fatalf("id = %v, want %s", payload["id"], testRoomID)
			}
			if calls != 1 {
				t.Fatalf("Store.Create calls = %d, want 1", calls)
			}
			if gotApp != "test-app" {
				t.Fatalf("app = %q, want test-app", gotApp)
			}
			if gotCreator != "service:svc-admin" {
				t.Fatalf("creator = %q, want service:svc-admin", gotCreator)
			}
			if tc.wantKey == nil {
				if gotConversation.ClientKey != nil {
					t.Fatalf("client_key = %q, want nil", *gotConversation.ClientKey)
				}
			} else if gotConversation.ClientKey == nil || *gotConversation.ClientKey != *tc.wantKey {
				t.Fatalf("client_key = %v, want %q", gotConversation.ClientKey, *tc.wantKey)
			}
		})
	}

	invalid := []struct {
		name string
		body string
	}{
		{"empty_client_key", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":""}`},
		{"null_client_key", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":null}`},
		{"numeric_client_key", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":123}`},
		{"invalid_client_key_chars", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":"bad key"}`},
		{"oversized_client_key", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":"` + strings.Repeat("x", 129) + `"}`},
		{"direct_with_client_key", `{"kind":"direct","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"},{"kind":"agent","sub":"bot"}],"client_key":"k1"}`},
		{"case_variant_client_key", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"Client_Key":"k1"}`},
		{"duplicate_client_key", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":"k1","client_key":"k2"}`},
		{"unknown_field", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"extra":true}`},
		{"trailing_token", groupBody + `{"extra":true}`},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			calls = 0
			rec := serve(t, h, http.MethodPost, "/v1/conversations", svcTok, tc.body)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
			if calls != 0 {
				t.Fatalf("Store.Create called %d times for rejected payload", calls)
			}
		})
	}

	t.Run("key_conflict", func(t *testing.T) {
		api := &API{
			Store: &fakeStore{
				createFn: func(_ context.Context, _, _ string, _ storage.Conversation) (string, error) {
					return "", storage.ErrConflict
				},
			},
			Auth: auth.verifier,
		}
		rec := serve(t, api.Handler(), http.MethodPost, "/v1/conversations", svcTok,
			`{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":"k1"}`)
		expectAPIError(t, rec, http.StatusConflict, "key_conflict")
	})
}

func TestDiscover(t *testing.T) {
	auth := newTestAuth(t)
	conversation := storage.PublicConversation{
		ID: testRoomID, Kind: "group", Visibility: "public", Admission: "managed", CreatedAt: "2026-12-04T12:00:00.123456Z",
	}

	var calls int
	var gotApp, gotAdmission, gotCursor string
	var gotLimit int
	page := storage.DiscoveryPage{Conversations: nil}
	api := &API{
		Store: &fakeStore{
			discoverFn: func(_ context.Context, app, admission, cursor string, limit int) (storage.DiscoveryPage, error) {
				calls++
				gotApp, gotAdmission, gotCursor, gotLimit = app, admission, cursor, limit
				return page, nil
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()
	tok := auth.token(t, "human", "alice", "discover")

	t.Run("defaults_and_empty_list", func(t *testing.T) {
		calls, page = 0, storage.DiscoveryPage{Conversations: nil}
		rec := serve(t, h, http.MethodGet, "/v1/discover/conversations", tok, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if got := strings.TrimSpace(rec.Body.String()); got != `{"conversations":[]}` {
			t.Fatalf("body = %s, want {\"conversations\":[]}", got)
		}
		if calls != 1 || gotApp != "test-app" || gotAdmission != "" || gotCursor != "" || gotLimit != 50 {
			t.Fatalf("Store.Discover got app=%q admission=%q cursor=%q limit=%d calls=%d", gotApp, gotAdmission, gotCursor, gotLimit, calls)
		}
	})

	t.Run("filters_and_next_cursor", func(t *testing.T) {
		calls, page = 0, storage.DiscoveryPage{Conversations: []storage.PublicConversation{conversation}, NextCursor: "next-token"}
		rec := serve(t, h, http.MethodGet, "/v1/discover/conversations?limit=25&admission=managed&cursor=abc", tok, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if calls != 1 || gotAdmission != "managed" || gotCursor != "abc" || gotLimit != 25 {
			t.Fatalf("Store.Discover got admission=%q cursor=%q limit=%d calls=%d", gotAdmission, gotCursor, gotLimit, calls)
		}
		var got storage.DiscoveryPage
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode page: %v", err)
		}
		if len(got.Conversations) != 1 || got.Conversations[0] != conversation || got.NextCursor != "next-token" {
			t.Fatalf("page = %+v", got)
		}
		payload := decodeObject(t, rec)
		if _, ok := payload["next_cursor"]; !ok {
			t.Fatalf("missing next_cursor in %s", rec.Body.String())
		}
	})

	t.Run("open_admission_and_max_cursor", func(t *testing.T) {
		calls = 0
		cursor := strings.Repeat("c", 256)
		rec := serve(t, h, http.MethodGet, "/v1/discover/conversations?admission=open&cursor="+cursor, tok, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if calls != 1 || gotAdmission != "open" || gotCursor != cursor {
			t.Fatalf("Store.Discover got admission=%q cursor=%q calls=%d", gotAdmission, gotCursor, calls)
		}
	})

	t.Run("any_principal_kind", func(t *testing.T) {
		for _, kind := range []string{"human", "agent", "service"} {
			t.Run(kind, func(t *testing.T) {
				calls = 0
				rec := serve(t, h, http.MethodGet, "/v1/discover/conversations?limit=1", auth.token(t, kind, "discoverer", "discover"), "")
				if rec.Code != http.StatusOK {
					t.Fatalf("%s: status = %d, want 200 (body=%s)", kind, rec.Code, rec.Body.String())
				}
				if calls != 1 {
					t.Fatalf("%s: Store.Discover calls = %d, want 1", kind, calls)
				}
			})
		}
	})

	t.Run("scope_denied", func(t *testing.T) {
		calls = 0
		rec := serve(t, h, http.MethodGet, "/v1/discover/conversations", auth.token(t, "human", "alice", "send"), "")
		expectAPIError(t, rec, http.StatusForbidden, "scope_denied")
		if calls != 0 {
			t.Fatalf("Store.Discover called despite scope denial")
		}
	})

	invalidQueries := []string{
		"?limit=0",
		"?limit=101",
		"?limit=abc",
		"?limit=",
		"?limit=1&limit=2",
		"?cursor=",
		"?cursor=x&cursor=y",
		"?cursor=" + strings.Repeat("c", 257),
		"?admission=",
		"?admission=closed",
		"?admission=open&admission=managed",
		"?unknown=1",
		"?limit=10&extra=1",
		"?after=0",
		"?limit=1;limit=2",
		"?limit=%ZZ",
	}
	for _, query := range invalidQueries {
		t.Run("invalid/"+query, func(t *testing.T) {
			calls = 0
			rec := serve(t, h, http.MethodGet, "/v1/discover/conversations"+query, tok, "")
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
			if calls != 0 {
				t.Fatalf("Store.Discover called for invalid query %q", query)
			}
		})
	}

	t.Run("store_invalid", func(t *testing.T) {
		api := &API{
			Store: &fakeStore{discoverFn: func(_ context.Context, _, _, _ string, _ int) (storage.DiscoveryPage, error) {
				return storage.DiscoveryPage{}, storage.ErrInvalid
			}},
			Auth: auth.verifier,
		}
		rec := serve(t, api.Handler(), http.MethodGet, "/v1/discover/conversations", tok, "")
		expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
	})

	t.Run("store_failure", func(t *testing.T) {
		api := &API{
			Store: &fakeStore{discoverFn: func(_ context.Context, _, _, _ string, _ int) (storage.DiscoveryPage, error) {
				return storage.DiscoveryPage{}, errors.New("database exploded")
			}},
			Auth: auth.verifier,
		}
		rec := serve(t, api.Handler(), http.MethodGet, "/v1/discover/conversations", tok, "")
		expectAPIError(t, rec, http.StatusServiceUnavailable, "storage_unavailable")
	})
}

func TestInvitationHappyPaths(t *testing.T) {
	auth := newTestAuth(t)
	writer := auth.token(t, "service", "svc-invites", "invites:write")
	reader := auth.token(t, "human", "alice", "invites:read")
	joiner := auth.token(t, "agent", "bot", "join")

	pending := storage.Invitation{
		ID: testInviteID, ConversationID: testRoomID, Inviter: "service:svc-invites", Invitee: "human:bob",
		Status: "pending", CreatedAt: "2026-12-04T00:00:00.000000Z", ExpiresAt: "2026-12-05T00:00:00.000000Z",
	}
	accepted := pending
	accepted.Status = "accepted"
	accepted.ResolvedAt = "2026-12-04T00:00:01.000000Z"

	var gotApp, gotRoom, gotInviteID, gotCursor string
	var gotActor identity.Principal
	var gotInput storage.CreateInviteInput
	var gotLimit int
	roomPage := storage.InvitationPage{Invitations: []storage.Invitation{pending}, NextCursor: "room-next"}
	incomingPage := storage.InvitationPage{Invitations: []storage.Invitation{pending}, NextCursor: "incoming-next"}

	api := &API{
		Store: &fakeStore{
			createInvitationFn: func(_ context.Context, app, conversationID string, actor identity.Principal, input storage.CreateInviteInput) (storage.Invitation, error) {
				gotApp, gotRoom, gotActor, gotInput = app, conversationID, actor, input
				return pending, nil
			},
			listRoomInvitationsFn: func(_ context.Context, app, conversationID string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error) {
				gotApp, gotRoom, gotActor, gotCursor, gotLimit = app, conversationID, actor, cursor, limit
				return roomPage, nil
			},
			revokeInvitationFn: func(_ context.Context, app, conversationID, inviteID string, actor identity.Principal) error {
				gotApp, gotRoom, gotInviteID, gotActor = app, conversationID, inviteID, actor
				return nil
			},
			listIncomingInvitationsFn: func(_ context.Context, app string, actor identity.Principal, cursor string, limit int) (storage.InvitationPage, error) {
				gotApp, gotActor, gotCursor, gotLimit = app, actor, cursor, limit
				return incomingPage, nil
			},
			acceptInvitationFn: func(_ context.Context, app, inviteID string, actor identity.Principal) (storage.Invitation, error) {
				gotApp, gotInviteID, gotActor = app, inviteID, actor
				return accepted, nil
			},
			declineInvitationFn: func(_ context.Context, app, inviteID string, actor identity.Principal) error {
				gotApp, gotInviteID, gotActor = app, inviteID, actor
				return nil
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()
	roomPath := "/v1/conversations/" + testRoomID + "/invitations"

	t.Run("create_invitation", func(t *testing.T) {
		gotApp, gotRoom, gotActor, gotInput = "", "", identity.Principal{}, storage.CreateInviteInput{}
		rec := serve(t, h, http.MethodPost, roomPath, writer, `{"kind":"human","sub":"bob","ttl_seconds":60}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		payload := decodeObject(t, rec)
		for key, want := range map[string]any{
			"id": testInviteID, "conversation_id": testRoomID, "inviter": "service:svc-invites",
			"invitee": "human:bob", "status": "pending", "created_at": pending.CreatedAt, "expires_at": pending.ExpiresAt,
		} {
			if payload[key] != want {
				t.Fatalf("response[%q] = %v, want %v (body=%s)", key, payload[key], want, rec.Body.String())
			}
		}
		if _, exists := payload["resolved_at"]; exists {
			t.Fatalf("pending invitation exposed resolved_at: %s", rec.Body.String())
		}
		if gotApp != "test-app" || gotRoom != testRoomID || gotActor != (identity.Principal{Kind: "service", Subject: "svc-invites"}) {
			t.Fatalf("Store.CreateInvitation got app=%q room=%q actor=%+v", gotApp, gotRoom, gotActor)
		}
		if gotInput.Kind != "human" || gotInput.Subject != "bob" || gotInput.TTLSeconds == nil || *gotInput.TTLSeconds != 60 {
			t.Fatalf("Store.CreateInvitation input = %+v", gotInput)
		}

		gotInput = storage.CreateInviteInput{}
		rec = serve(t, h, http.MethodPost, roomPath, writer, `{"kind":"agent","sub":"bot"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("omitted ttl: status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotInput.TTLSeconds != nil {
			t.Fatalf("omitted ttl_seconds forwarded as %v, want nil", *gotInput.TTLSeconds)
		}
	})

	t.Run("list_room_invitations", func(t *testing.T) {
		roomPage = storage.InvitationPage{Invitations: []storage.Invitation{pending}, NextCursor: "room-next"}
		rec := serve(t, h, http.MethodGet, roomPath+"?limit=7&cursor=room-cursor", reader, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotApp != "test-app" || gotRoom != testRoomID || gotActor != (identity.Principal{Kind: "human", Subject: "alice"}) || gotCursor != "room-cursor" || gotLimit != 7 {
			t.Fatalf("Store.ListRoomInvitations got app=%q room=%q actor=%+v cursor=%q limit=%d", gotApp, gotRoom, gotActor, gotCursor, gotLimit)
		}
		payload := decodeObject(t, rec)
		if payload["next_cursor"] != "room-next" {
			t.Fatalf("next_cursor = %v, want room-next", payload["next_cursor"])
		}
		invitations, ok := payload["invitations"].([]any)
		if !ok || len(invitations) != 1 {
			t.Fatalf("invitations = %v, want one element", payload["invitations"])
		}

		roomPage = storage.InvitationPage{Invitations: nil}
		rec = serve(t, h, http.MethodGet, roomPath, reader, "")
		if got := strings.TrimSpace(rec.Body.String()); got != `{"invitations":[]}` {
			t.Fatalf("empty room page = %s, want {\"invitations\":[]}", got)
		}
	})

	t.Run("revoke_invitation", func(t *testing.T) {
		rec := serve(t, h, http.MethodPost, roomPath+"/"+testInviteID+"/revoke", writer, "")
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204 (body=%s)", rec.Code, rec.Body.String())
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("204 response body = %q, want empty", rec.Body.String())
		}
		if gotApp != "test-app" || gotRoom != testRoomID || gotInviteID != testInviteID ||
			gotActor != (identity.Principal{Kind: "service", Subject: "svc-invites"}) {
			t.Fatalf("Store.RevokeInvitation got app=%q room=%q invite=%q actor=%+v", gotApp, gotRoom, gotInviteID, gotActor)
		}
	})

	t.Run("list_incoming_invitations", func(t *testing.T) {
		incomingPage = storage.InvitationPage{Invitations: []storage.Invitation{pending}, NextCursor: "incoming-next"}
		rec := serve(t, h, http.MethodGet, "/v1/invitations?limit=9&cursor=incoming-cursor", reader, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotApp != "test-app" || gotActor != (identity.Principal{Kind: "human", Subject: "alice"}) || gotCursor != "incoming-cursor" || gotLimit != 9 {
			t.Fatalf("Store.ListIncomingInvitations got app=%q actor=%+v cursor=%q limit=%d", gotApp, gotActor, gotCursor, gotLimit)
		}
		payload := decodeObject(t, rec)
		if payload["next_cursor"] != "incoming-next" {
			t.Fatalf("next_cursor = %v, want incoming-next", payload["next_cursor"])
		}

		incomingPage = storage.InvitationPage{}
		rec = serve(t, h, http.MethodGet, "/v1/invitations", reader, "")
		if got := strings.TrimSpace(rec.Body.String()); got != `{"invitations":[]}` {
			t.Fatalf("empty incoming page = %s, want {\"invitations\":[]}", got)
		}
	})

	t.Run("accept_invitation", func(t *testing.T) {
		rec := serve(t, h, http.MethodPost, "/v1/invitations/"+testInviteID+"/accept", joiner, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		payload := decodeObject(t, rec)
		if payload["status"] != "accepted" || payload["resolved_at"] != accepted.ResolvedAt || payload["conversation_id"] != testRoomID {
			t.Fatalf("unexpected accepted invitation: %s", rec.Body.String())
		}
		if gotApp != "test-app" || gotInviteID != testInviteID || gotActor != (identity.Principal{Kind: "agent", Subject: "bot"}) {
			t.Fatalf("Store.AcceptInvitation got app=%q invite=%q actor=%+v", gotApp, gotInviteID, gotActor)
		}
	})

	t.Run("decline_invitation", func(t *testing.T) {
		rec := serve(t, h, http.MethodPost, "/v1/invitations/"+testInviteID+"/decline", joiner, "")
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204 (body=%s)", rec.Code, rec.Body.String())
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("204 response body = %q, want empty", rec.Body.String())
		}
		if gotApp != "test-app" || gotInviteID != testInviteID || gotActor != (identity.Principal{Kind: "agent", Subject: "bot"}) {
			t.Fatalf("Store.DeclineInvitation got app=%q invite=%q actor=%+v", gotApp, gotInviteID, gotActor)
		}
	})
}

func TestInvitationAuthScopeAndUUIDValidation(t *testing.T) {
	auth := newTestAuth(t)
	called := false
	store := &fakeStore{
		discoverFn: func(_ context.Context, _, _, _ string, _ int) (storage.DiscoveryPage, error) {
			called = true
			return storage.DiscoveryPage{}, nil
		},
		createInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal, _ storage.CreateInviteInput) (storage.Invitation, error) {
			called = true
			return storage.Invitation{}, nil
		},
		listRoomInvitationsFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string, _ int) (storage.InvitationPage, error) {
			called = true
			return storage.InvitationPage{}, nil
		},
		revokeInvitationFn: func(_ context.Context, _, _, _ string, _ identity.Principal) error {
			called = true
			return nil
		},
		listIncomingInvitationsFn: func(_ context.Context, _ string, _ identity.Principal, _ string, _ int) (storage.InvitationPage, error) {
			called = true
			return storage.InvitationPage{}, nil
		},
		acceptInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) (storage.Invitation, error) {
			called = true
			return storage.Invitation{}, nil
		},
		declineInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
			called = true
			return nil
		},
	}
	api := &API{Store: store, Auth: auth.verifier}
	h := api.Handler()

	roomInvites := "/v1/conversations/" + testRoomID + "/invitations"
	routes := []struct {
		name, method, path, body, scope string
		want                            int
	}{
		{"discover", http.MethodGet, "/v1/discover/conversations", "", "discover", http.StatusOK},
		{"create_invitation", http.MethodPost, roomInvites, `{"kind":"human","sub":"bob"}`, "invites:write", http.StatusOK},
		{"list_room_invitations", http.MethodGet, roomInvites, "", "invites:read", http.StatusOK},
		{"revoke_invitation", http.MethodPost, roomInvites + "/" + testInviteID + "/revoke", "", "invites:write", http.StatusNoContent},
		{"list_invitations", http.MethodGet, "/v1/invitations", "", "invites:read", http.StatusOK},
		{"accept_invitation", http.MethodPost, "/v1/invitations/" + testInviteID + "/accept", "", "join", http.StatusOK},
		{"decline_invitation", http.MethodPost, "/v1/invitations/" + testInviteID + "/decline", "", "join", http.StatusNoContent},
	}

	for _, route := range routes {
		t.Run("scope_denied/"+route.name, func(t *testing.T) {
			called = false
			rec := serve(t, h, route.method, route.path, auth.token(t, "human", "alice", "send"), route.body)
			expectAPIError(t, rec, http.StatusForbidden, "scope_denied")
			if called {
				t.Fatalf("store invoked despite scope denial")
			}
		})
	}

	for _, route := range routes {
		for _, kind := range []string{"human", "agent", "service"} {
			t.Run("any_kind/"+route.name+"/"+kind, func(t *testing.T) {
				called = false
				rec := serve(t, h, route.method, route.path, auth.token(t, kind, kind+"-subject", route.scope), route.body)
				if rec.Code != route.want {
					t.Fatalf("%s: status = %d, want %d (body=%s)", kind, rec.Code, route.want, rec.Body.String())
				}
				if !called {
					t.Fatalf("%s: store was not invoked", kind)
				}
			})
		}
	}

	invalidUUIDs := []struct {
		name, method, path, body, scope string
	}{
		{"create_invalid_room", http.MethodPost, "/v1/conversations/not-a-uuid/invitations", `{"kind":"human","sub":"bob"}`, "invites:write"},
		{"list_invalid_room", http.MethodGet, "/v1/conversations/not-a-uuid/invitations", "", "invites:read"},
		{"revoke_invalid_room", http.MethodPost, "/v1/conversations/not-a-uuid/invitations/" + testInviteID + "/revoke", "", "invites:write"},
		{"revoke_invalid_invite", http.MethodPost, roomInvites + "/not-a-uuid/revoke", "", "invites:write"},
		{"accept_invalid_invite", http.MethodPost, "/v1/invitations/not-a-uuid/accept", "", "join"},
		{"decline_invalid_invite", http.MethodPost, "/v1/invitations/not-a-uuid/decline", "", "join"},
	}
	for _, tc := range invalidUUIDs {
		t.Run(tc.name, func(t *testing.T) {
			called = false
			rec := serve(t, h, tc.method, tc.path, auth.token(t, "human", "alice", tc.scope), tc.body)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
			if called {
				t.Fatalf("store invoked despite invalid UUID")
			}
		})
	}
}

func TestInvitationEmptyBody(t *testing.T) {
	auth := newTestAuth(t)
	called := false
	store := &fakeStore{
		revokeInvitationFn: func(_ context.Context, _, _, _ string, _ identity.Principal) error {
			called = true
			return nil
		},
		acceptInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) (storage.Invitation, error) {
			called = true
			return storage.Invitation{ID: testInviteID, Status: "accepted"}, nil
		},
		declineInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
			called = true
			return nil
		},
	}
	api := &API{Store: store, Auth: auth.verifier}
	h := api.Handler()

	routes := []struct {
		name, path, scope string
		want              int
	}{
		{"revoke", "/v1/conversations/" + testRoomID + "/invitations/" + testInviteID + "/revoke", "invites:write", http.StatusNoContent},
		{"accept", "/v1/invitations/" + testInviteID + "/accept", "join", http.StatusOK},
		{"decline", "/v1/invitations/" + testInviteID + "/decline", "join", http.StatusNoContent},
	}
	for _, route := range routes {
		tok := auth.token(t, "human", "alice", route.scope)
		t.Run(route.name+"/rejects_bodies", func(t *testing.T) {
			for _, body := range []string{`{}`, `{"extra":true}`, `" "`, ` `, "\n\t"} {
				called = false
				rec := serve(t, h, http.MethodPost, route.path, tok, body)
				expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
				if called {
					t.Fatalf("store invoked for body %q", body)
				}
			}
		})

		t.Run(route.name+"/rejects_chunked_payload", func(t *testing.T) {
			called = false
			req := httptest.NewRequest(http.MethodPost, route.path, nil)
			req.Body = io.NopCloser(strings.NewReader(`{}`))
			req.ContentLength = -1
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
			if called {
				t.Fatalf("store invoked for chunked payload")
			}
		})

		t.Run(route.name+"/accepts_empty_bodies", func(t *testing.T) {
			called = false
			rec := serve(t, h, http.MethodPost, route.path, tok, "")
			if rec.Code != route.want {
				t.Fatalf("fixed empty body: status = %d, want %d (body=%s)", rec.Code, route.want, rec.Body.String())
			}
			if !called {
				t.Fatalf("fixed empty body: store not invoked")
			}

			called = false
			req := httptest.NewRequest(http.MethodPost, route.path, nil)
			req.Body = io.NopCloser(strings.NewReader(""))
			req.ContentLength = -1
			req.Header.Set("Authorization", "Bearer "+tok)
			rec = httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != route.want {
				t.Fatalf("chunked empty body: status = %d, want %d (body=%s)", rec.Code, route.want, rec.Body.String())
			}
			if !called {
				t.Fatalf("chunked empty body: store not invoked")
			}
		})
	}
}

func TestCreateInvitationStrictJSON(t *testing.T) {
	auth := newTestAuth(t)
	tok := auth.token(t, "service", "svc-invites", "invites:write")
	var calls int
	var gotTTL *int64
	api := &API{
		Store: &fakeStore{
			createInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal, input storage.CreateInviteInput) (storage.Invitation, error) {
				calls++
				gotTTL = input.TTLSeconds
				return storage.Invitation{ID: testInviteID, Status: "pending"}, nil
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()
	path := "/v1/conversations/" + testRoomID + "/invitations"

	valid := []struct {
		name string
		body string
		ttl  *int64
	}{
		{"omitted", `{"kind":"human","sub":"bob"}`, nil},
		{"minimum", `{"kind":"human","sub":"bob","ttl_seconds":1}`, func() *int64 { v := int64(1); return &v }()},
		{"default", `{"kind":"human","sub":"bob","ttl_seconds":86400}`, func() *int64 { v := int64(86400); return &v }()},
		{"maximum", `{"kind":"human","sub":"bob","ttl_seconds":604800}`, func() *int64 { v := int64(604800); return &v }()},
	}
	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			calls, gotTTL = 0, nil
			rec := serve(t, h, http.MethodPost, path, tok, tc.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
			}
			if calls != 1 {
				t.Fatalf("Store.CreateInvitation calls = %d, want 1", calls)
			}
			if tc.ttl == nil {
				if gotTTL != nil {
					t.Fatalf("ttl = %d, want nil", *gotTTL)
				}
			} else if gotTTL == nil || *gotTTL != *tc.ttl {
				t.Fatalf("ttl = %v, want %d", gotTTL, *tc.ttl)
			}
		})
	}

	invalid := []struct {
		name string
		body string
	}{
		{"ttl_zero", `{"kind":"human","sub":"bob","ttl_seconds":0}`},
		{"ttl_negative", `{"kind":"human","sub":"bob","ttl_seconds":-1}`},
		{"ttl_above_max", `{"kind":"human","sub":"bob","ttl_seconds":604801}`},
		{"ttl_float_zero", `{"kind":"human","sub":"bob","ttl_seconds":1.0}`},
		{"ttl_float_fraction", `{"kind":"human","sub":"bob","ttl_seconds":1.5}`},
		{"ttl_exponent_zero", `{"kind":"human","sub":"bob","ttl_seconds":1e0}`},
		{"ttl_exponent_two", `{"kind":"human","sub":"bob","ttl_seconds":1e2}`},
		{"ttl_negative_zero", `{"kind":"human","sub":"bob","ttl_seconds":-0}`},
		{"ttl_null", `{"kind":"human","sub":"bob","ttl_seconds":null}`},
		{"ttl_string", `{"kind":"human","sub":"bob","ttl_seconds":"60"}`},
		{"ttl_bool", `{"kind":"human","sub":"bob","ttl_seconds":true}`},
		{"ttl_overflow", `{"kind":"human","sub":"bob","ttl_seconds":9223372036854775808}`},
		{"ttl_object", `{"kind":"human","sub":"bob","ttl_seconds":{}}`},
		{"ttl_array", `{"kind":"human","sub":"bob","ttl_seconds":[]}`},
		{"ttl_duplicate", `{"kind":"human","sub":"bob","ttl_seconds":60,"ttl_seconds":61}`},
		{"ttl_case_variant", `{"kind":"human","sub":"bob","TTL_SECONDS":60}`},
		{"unknown_field", `{"kind":"human","sub":"bob","ttl_seconds":60,"extra":true}`},
		{"trailing_token", `{"kind":"human","sub":"bob","ttl_seconds":60}{"extra":true}`},
		{"missing_kind", `{"sub":"bob"}`},
		{"missing_sub", `{"kind":"human"}`},
		{"null_kind", `{"kind":null,"sub":"bob"}`},
		{"null_sub", `{"kind":"human","sub":null}`},
		{"invalid_kind", `{"kind":"alien","sub":"bob"}`},
		{"invalid_sub", `{"kind":"human","sub":"bob smith"}`},
		{"empty_sub", `{"kind":"human","sub":""}`},
		{"empty_body", ``},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			calls = 0
			rec := serve(t, h, http.MethodPost, path, tok, tc.body)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
			if calls != 0 {
				t.Fatalf("Store.CreateInvitation called for rejected body %q", tc.body)
			}
		})
	}
}

func TestInvitationErrorMappingAndCounters(t *testing.T) {
	auth := newTestAuth(t)
	var storeErr error
	store := &fakeStore{
		discoverFn: func(_ context.Context, _, _, _ string, _ int) (storage.DiscoveryPage, error) {
			return storage.DiscoveryPage{}, storeErr
		},
		createInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal, _ storage.CreateInviteInput) (storage.Invitation, error) {
			return storage.Invitation{}, storeErr
		},
		listRoomInvitationsFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string, _ int) (storage.InvitationPage, error) {
			return storage.InvitationPage{}, storeErr
		},
		revokeInvitationFn: func(_ context.Context, _, _, _ string, _ identity.Principal) error {
			return storeErr
		},
		listIncomingInvitationsFn: func(_ context.Context, _ string, _ identity.Principal, _ string, _ int) (storage.InvitationPage, error) {
			return storage.InvitationPage{}, storeErr
		},
		acceptInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) (storage.Invitation, error) {
			return storage.Invitation{}, storeErr
		},
		declineInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
			return storeErr
		},
	}
	api := &API{Store: store, Auth: auth.verifier}
	h := api.Handler()

	routes := []struct {
		name, method, path, body, scope string
	}{
		{"discover", http.MethodGet, "/v1/discover/conversations", "", "discover"},
		{"create_invitation", http.MethodPost, "/v1/conversations/" + testRoomID + "/invitations", `{"kind":"human","sub":"bob"}`, "invites:write"},
		{"list_room_invitations", http.MethodGet, "/v1/conversations/" + testRoomID + "/invitations", "", "invites:read"},
		{"revoke_invitation", http.MethodPost, "/v1/conversations/" + testRoomID + "/invitations/" + testInviteID + "/revoke", "", "invites:write"},
		{"list_invitations", http.MethodGet, "/v1/invitations", "", "invites:read"},
		{"accept_invitation", http.MethodPost, "/v1/invitations/" + testInviteID + "/accept", "", "join"},
		{"decline_invitation", http.MethodPost, "/v1/invitations/" + testInviteID + "/decline", "", "join"},
	}
	errorsBySentinel := []struct {
		name       string
		err        error
		status     int
		code       string
		clientSide bool
	}{
		{"already_member", storage.ErrAlreadyMember, http.StatusConflict, "already_member", true},
		{"invite_pending", storage.ErrInvitePending, http.StatusConflict, "invite_pending", true},
		{"invite_accepted", storage.ErrInviteAccepted, http.StatusConflict, "invite_accepted", true},
		{"hidden", storage.ErrHidden, http.StatusNotFound, "unavailable", true},
		{"invalid", storage.ErrInvalid, http.StatusBadRequest, "invalid_request", true},
		{"conflict", storage.ErrConflict, http.StatusConflict, "key_conflict", true},
		{"last_manager", storage.ErrLastManager, http.StatusConflict, "last_manager", true},
		{"raw", errors.New("raw database failure with secret"), http.StatusServiceUnavailable, "storage_unavailable", false},
	}

	clientErrors, storageErrors := 0, 0
	for _, route := range routes {
		tok := auth.token(t, "service", "svc", route.scope)
		for _, tc := range errorsBySentinel {
			t.Run(tc.name+"/"+route.name, func(t *testing.T) {
				storeErr = tc.err
				rec := serve(t, h, route.method, route.path, tok, route.body)
				expectAPIError(t, rec, tc.status, tc.code)
			})
			if tc.clientSide {
				clientErrors++
			} else {
				storageErrors++
			}
		}
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"messaging_client_errors_total " + strconv.Itoa(clientErrors) + "\n",
		"messaging_storage_errors_total " + strconv.Itoa(storageErrors) + "\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

func TestInvitationPrivacyLogging(t *testing.T) {
	auth := newTestAuth(t)
	logs := captureLogs(t)

	const (
		callerSub       = "privacy-caller-subject"
		inviterSubject  = "privacy-inviter-subject"
		inviteeSubject  = "privacy-invitee-subject"
		clientKey       = "privacy-client-key-value"
		cursor          = "privacy-cursor-value"
		rawError        = "privacy raw database error detail"
		secretInviteID  = "aaaaaaaa-1111-2222-3333-444444444444"
		invalidInviteID = "privacy-invalid-invite-id"
	)
	pending := storage.Invitation{
		ID: secretInviteID, ConversationID: testRoomID, Inviter: "human:" + inviterSubject, Invitee: "human:" + inviteeSubject,
		Status: "pending", CreatedAt: "2026-12-04T00:00:00.000000Z", ExpiresAt: "2026-12-05T00:00:00.000000Z",
	}
	accepted := pending
	accepted.Status = "accepted"
	accepted.ResolvedAt = "2026-12-04T00:00:01.000000Z"

	var storeErr error
	store := &fakeStore{
		createFn: func(_ context.Context, _, _ string, _ storage.Conversation) (string, error) {
			return testRoomID, nil
		},
		discoverFn: func(_ context.Context, _, _, _ string, _ int) (storage.DiscoveryPage, error) {
			return storage.DiscoveryPage{Conversations: []storage.PublicConversation{{
				ID: testRoomID, Kind: "group", Visibility: "public", Admission: "managed", CreatedAt: pending.CreatedAt,
			}}}, nil
		},
		createInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal, _ storage.CreateInviteInput) (storage.Invitation, error) {
			return pending, storeErr
		},
		listRoomInvitationsFn: func(_ context.Context, _, _ string, _ identity.Principal, _ string, _ int) (storage.InvitationPage, error) {
			return storage.InvitationPage{Invitations: []storage.Invitation{pending}}, storeErr
		},
		revokeInvitationFn: func(_ context.Context, _, _, _ string, _ identity.Principal) error {
			return storeErr
		},
		listIncomingInvitationsFn: func(_ context.Context, _ string, _ identity.Principal, _ string, _ int) (storage.InvitationPage, error) {
			return storage.InvitationPage{Invitations: []storage.Invitation{pending}}, storeErr
		},
		acceptInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) (storage.Invitation, error) {
			return accepted, storeErr
		},
		declineInvitationFn: func(_ context.Context, _, _ string, _ identity.Principal) error {
			return storeErr
		},
	}
	api := &API{Store: store, Auth: auth.verifier}
	h := api.Handler()

	svcProvision := auth.token(t, "service", "privacy-provisioner", "provision")
	writer := auth.token(t, "human", callerSub, "invites:write")
	reader := auth.token(t, "agent", callerSub, "invites:read")
	joiner := auth.token(t, "service", "privacy-joiner", "join")
	discoverer := auth.token(t, "human", callerSub, "discover")
	roomInvites := "/v1/conversations/" + testRoomID + "/invitations"

	requests := []struct {
		method, path, body, token string
	}{
		{http.MethodPost, "/v1/conversations", `{"kind":"group","visibility":"private","admission":"managed","members":[{"kind":"human","sub":"alice"}],"client_key":"` + clientKey + `"}`, svcProvision},
		{http.MethodGet, "/v1/discover/conversations?cursor=" + cursor + "&admission=managed", "", discoverer},
		{http.MethodPost, roomInvites, `{"kind":"human","sub":"` + inviteeSubject + `"}`, writer},
		{http.MethodGet, roomInvites + "?cursor=" + cursor, "", reader},
		{http.MethodPost, roomInvites + "/" + secretInviteID + "/revoke", "", writer},
		{http.MethodGet, "/v1/invitations?cursor=" + cursor, "", reader},
		{http.MethodPost, "/v1/invitations/" + secretInviteID + "/accept", "", joiner},
		{http.MethodPost, "/v1/invitations/" + secretInviteID + "/decline", "", joiner},
		{http.MethodPost, "/v1/invitations/" + invalidInviteID + "/accept", "", joiner},
	}
	for _, req := range requests {
		serve(t, h, req.method, req.path, req.token, req.body)
	}

	// Error logs must only contain allowlisted low-cardinality fields.
	storeErr = errors.New(rawError)
	serve(t, h, http.MethodPost, "/v1/invitations/"+secretInviteID+"/accept", joiner, "")

	combined := logs.String()
	if strings.TrimSpace(combined) == "" {
		t.Fatal("expected request logs")
	}
	for _, sensitive := range []string{
		svcProvision, writer, reader, joiner, discoverer,
		callerSub, inviterSubject, inviteeSubject, clientKey, cursor, rawError,
		secretInviteID, invalidInviteID, testRoomID, "alice",
	} {
		if strings.Contains(combined, sensitive) {
			t.Fatalf("logs leaked sensitive value %q:\n%s", sensitive, combined)
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(combined), "\n") {
		entry := parseLogEntry(t, line)
		for _, key := range []string{"id", "invite_id", "cursor", "client_key", "inviter", "invitee", "subject", "sub", "body", "payload", "authorization", "token"} {
			if _, exists := entry[key]; exists {
				t.Fatalf("log entry contains high-cardinality key %q: %+v", key, entry)
			}
		}
		for _, required := range []string{"operation", "status", "outcome", "duration_ms"} {
			if _, exists := entry[required]; !exists {
				t.Fatalf("log entry missing %q: %+v", required, entry)
			}
		}
	}
}

func TestNewRoutesWrongMethods(t *testing.T) {
	auth := newTestAuth(t)
	api := &API{Store: &fakeStore{}, Auth: auth.verifier}
	h := api.Handler()

	cases := []struct {
		method, path string
		wantAllow    []string
	}{
		{http.MethodGet, "/v1/conversations", []string{"POST"}},
		{http.MethodPost, "/v1/discover/conversations", []string{"GET"}},
		{http.MethodDelete, "/v1/discover/conversations", []string{"GET"}},
		{http.MethodPost, "/v1/invitations", []string{"GET"}},
		{http.MethodDelete, "/v1/conversations/" + testRoomID + "/invitations", []string{"GET", "POST"}},
		{http.MethodGet, "/v1/conversations/" + testRoomID + "/invitations/" + testInviteID + "/revoke", []string{"POST"}},
		{http.MethodGet, "/v1/invitations/" + testInviteID + "/accept", []string{"POST"}},
		{http.MethodDelete, "/v1/invitations/" + testInviteID + "/decline", []string{"POST"}},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s: status = %d, want 405 (body=%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
		if got := decodeError(t, rec); got != "method_not_allowed" {
			t.Fatalf("%s %s: error = %q, want method_not_allowed", tc.method, tc.path, got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s %s: Cache-Control = %q, want no-store", tc.method, tc.path, got)
		}
		allow := rec.Header().Get("Allow")
		for _, want := range tc.wantAllow {
			if !strings.Contains(allow, want) {
				t.Fatalf("%s %s: Allow = %q, want containing %q", tc.method, tc.path, allow, want)
			}
		}
	}
}

func TestInvitationNilStore(t *testing.T) {
	auth := newTestAuth(t)
	h := (&API{Auth: auth.verifier}).Handler()
	roomInvites := "/v1/conversations/" + testRoomID + "/invitations"

	valid := []struct {
		name, method, path, body, scope string
	}{
		{"discover", http.MethodGet, "/v1/discover/conversations", "", "discover"},
		{"create_invitation", http.MethodPost, roomInvites, `{"kind":"human","sub":"bob"}`, "invites:write"},
		{"list_room_invitations", http.MethodGet, roomInvites, "", "invites:read"},
		{"revoke_invitation", http.MethodPost, roomInvites + "/" + testInviteID + "/revoke", "", "invites:write"},
		{"list_invitations", http.MethodGet, "/v1/invitations", "", "invites:read"},
		{"accept_invitation", http.MethodPost, "/v1/invitations/" + testInviteID + "/accept", "", "join"},
		{"decline_invitation", http.MethodPost, "/v1/invitations/" + testInviteID + "/decline", "", "join"},
	}
	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			rec := serve(t, h, tc.method, tc.path, auth.token(t, "service", "svc", tc.scope), tc.body)
			expectAPIError(t, rec, http.StatusServiceUnavailable, "storage_unavailable")
		})
	}

	invalid := []struct {
		name, method, path, body, scope string
	}{
		{"discover_bad_query", http.MethodGet, "/v1/discover/conversations?limit=0", "", "discover"},
		{"create_bad_ttl", http.MethodPost, roomInvites, `{"kind":"human","sub":"bob","ttl_seconds":0}`, "invites:write"},
		{"list_room_bad_query", http.MethodGet, roomInvites + "?admission=open", "", "invites:read"},
		{"revoke_nonempty_body", http.MethodPost, roomInvites + "/" + testInviteID + "/revoke", `{}`, "invites:write"},
		{"list_incoming_bad_query", http.MethodGet, "/v1/invitations?cursor=", "", "invites:read"},
		{"accept_nonempty_body", http.MethodPost, "/v1/invitations/" + testInviteID + "/accept", `{}`, "join"},
		{"decline_nonempty_body", http.MethodPost, "/v1/invitations/" + testInviteID + "/decline", ` `, "join"},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			rec := serve(t, h, tc.method, tc.path, auth.token(t, "service", "svc", tc.scope), tc.body)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
		})
	}
}

func TestCanonicalRedirectNoStoreAndMultiContentType(t *testing.T) {
	auth := newTestAuth(t)
	store := &fakeStore{}
	api := &API{
		Store:      store,
		ReadyCheck: func(context.Context) error { return nil },
		Auth:       auth.verifier,
	}
	h := api.Handler()

	// Canonical-path 301 redirects preserve query strings (e.g., cursors) and must carry no-store.
	for _, rawPath := range []string{
		"/v1//invitations?cursor=opaque",
		"/v1/./discover/conversations?cursor=opaque",
	} {
		req := httptest.NewRequest(http.MethodGet, rawPath, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMovedPermanently {
			t.Fatalf("GET %s: status = %d, want 301", rawPath, rec.Code)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("GET %s: Cache-Control = %q, want no-store", rawPath, got)
		}
	}

	// Operational endpoints also receive Cache-Control: no-store from the outer wrapper.
	for _, opPath := range []string{"/healthz", "/readyz", "/metrics"} {
		req := httptest.NewRequest(http.MethodGet, opPath, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("GET %s: Cache-Control = %q, want no-store", opPath, got)
		}
	}

	// Explicit empty or multiple Content-Type headers are rejected before storage.
	tok := auth.token(t, "service", "svc", "invites:write")
	for _, tc := range []struct {
		name   string
		values []string
	}{
		{"empty_header", []string{""}},
		{"conflicting_second_header", []string{"application/json", "text/plain"}},
		{"duplicate_json_header", []string{"application/json", "application/json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/conversations/"+testRoomID+"/invitations", strings.NewReader(`{"kind":"human","sub":"bob"}`))
			req.Header.Set("Authorization", "Bearer "+tok)
			req.Header["Content-Type"] = tc.values
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
		})
	}
}
