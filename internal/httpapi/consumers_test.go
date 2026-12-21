package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/storage"
)

type trackingConsumerStore struct {
	fakeStore
	called atomic.Bool
}

func (s *trackingConsumerStore) mark() { s.called.Store(true) }

func (s *trackingConsumerStore) CreateSubscription(context.Context, string, identity.Principal, storage.SubscriptionCreate) (storage.Subscription, bool, error) {
	s.mark()
	return storage.Subscription{}, false, nil
}
func (s *trackingConsumerStore) ListSubscriptions(context.Context, string, identity.Principal) ([]storage.Subscription, error) {
	s.mark()
	return nil, nil
}
func (s *trackingConsumerStore) GetSubscription(context.Context, string, string, identity.Principal) (storage.Subscription, error) {
	s.mark()
	return storage.Subscription{}, nil
}
func (s *trackingConsumerStore) DeleteSubscription(context.Context, string, string, identity.Principal) error {
	s.mark()
	return nil
}
func (s *trackingConsumerStore) LeaseDeliveries(context.Context, string, string, identity.Principal, storage.LeaseOptions) (storage.LeaseResult, error) {
	s.mark()
	return storage.LeaseResult{}, nil
}
func (s *trackingConsumerStore) AckDeliveries(context.Context, string, string, identity.Principal, []storage.AckItem) (storage.AckResult, error) {
	s.mark()
	return storage.AckResult{}, nil
}
func (s *trackingConsumerStore) NackDelivery(context.Context, string, string, identity.Principal, storage.NackInput) (storage.NackResult, error) {
	s.mark()
	return storage.NackResult{}, nil
}
func (s *trackingConsumerStore) ExtendDelivery(context.Context, string, string, identity.Principal, storage.ExtendInput) (storage.ExtendResult, error) {
	s.mark()
	return storage.ExtendResult{}, nil
}
func (s *trackingConsumerStore) ListQuarantine(context.Context, string, string, identity.Principal, string, int) (storage.QuarantinePage, error) {
	s.mark()
	return storage.QuarantinePage{}, nil
}
func (s *trackingConsumerStore) RequeueDelivery(context.Context, string, string, string, identity.Principal) error {
	s.mark()
	return nil
}
func (s *trackingConsumerStore) ResetSubscription(context.Context, string, string, identity.Principal, string) (storage.Subscription, error) {
	s.mark()
	return storage.Subscription{}, nil
}

type subscriptionRoute struct {
	name, method, path, body string
}

func subscriptionRoutes() []subscriptionRoute {
	id := testSubscriptionID
	eventID := testEventID
	token := testLeaseToken
	return []subscriptionRoute{
		{"create", http.MethodPost, "/v1/subscriptions", `{}`},
		{"list", http.MethodGet, "/v1/subscriptions", ""},
		{"get", http.MethodGet, "/v1/subscriptions/" + id, ""},
		{"delete", http.MethodPost, "/v1/subscriptions/" + id + "/delete", ""},
		{"lease", http.MethodPost, "/v1/subscriptions/" + id + "/lease", `{}`},
		{"ack", http.MethodPost, "/v1/subscriptions/" + id + "/ack",
			`{"items":[{"event_id":"` + eventID + `","lease_token":"` + token + `"}]}`},
		{"nack", http.MethodPost, "/v1/subscriptions/" + id + "/nack",
			`{"event_id":"` + eventID + `","lease_token":"` + token + `"}`},
		{"extend", http.MethodPost, "/v1/subscriptions/" + id + "/extend",
			`{"event_id":"` + eventID + `","lease_token":"` + token + `","visibility_ms":5000}`},
		{"quarantine", http.MethodGet, "/v1/subscriptions/" + id + "/quarantine", ""},
		{"requeue", http.MethodPost, "/v1/subscriptions/" + id + "/quarantine/" + eventID + "/requeue", ""},
		{"reset", http.MethodPost, "/v1/subscriptions/" + id + "/reset", `{"start_mode":"head"}`},
	}
}

func TestSubscriptionAuthGateAgentOnly(t *testing.T) {
	auth := newTestAuth(t)
	badRoutes := []subscriptionRoute{
		{"create", http.MethodPost, "/v1/subscriptions", `{not-json`},
		{"list", http.MethodGet, "/v1/subscriptions?bad=1", ""},
		{"get", http.MethodGet, "/v1/subscriptions/not-a-uuid", ""},
		{"delete", http.MethodPost, "/v1/subscriptions/not-a-uuid/delete", `{"x":1}`},
		{"lease", http.MethodPost, "/v1/subscriptions/not-a-uuid/lease", `{not-json`},
		{"ack", http.MethodPost, "/v1/subscriptions/not-a-uuid/ack", `{"items":[]}`},
		{"nack", http.MethodPost, "/v1/subscriptions/not-a-uuid/nack", `{not-json`},
		{"extend", http.MethodPost, "/v1/subscriptions/not-a-uuid/extend", `{not-json`},
		{"quarantine", http.MethodGet, "/v1/subscriptions/not-a-uuid/quarantine?limit=0", ""},
		{"requeue", http.MethodPost, "/v1/subscriptions/not-a-uuid/quarantine/not-an-id/requeue", `{"x":1}`},
		{"reset", http.MethodPost, "/v1/subscriptions/not-a-uuid/reset", `{not-json`},
	}
	for _, kind := range []string{"service", "human"} {
		for _, scope := range []string{"events:consume", "events:consume send"} {
			t.Run(kind+"_"+scope, func(t *testing.T) {
				for _, rt := range badRoutes {
					store := &trackingConsumerStore{}
					api := &API{Store: store, Auth: auth.verifier}
					h := api.Handler()
					tok := auth.token(t, kind, "caller-sub", scope)
					rec := serve(t, h, rt.method, rt.path, tok, rt.body)
					if rec.Code != http.StatusForbidden {
						t.Fatalf("%s: status = %d, want 403 (body=%s)", rt.name, rec.Code, rec.Body.String())
					}
					if got := decodeError(t, rec); got != "scope_denied" {
						t.Fatalf("%s: error = %q, want scope_denied", rt.name, got)
					}
					if store.called.Load() {
						t.Fatalf("%s: store invoked despite principal kind denial", rt.name)
					}
				}
			})
		}
	}

	t.Run("agent_without_scope_denied", func(t *testing.T) {
		for _, rt := range subscriptionRoutes() {
			store := &trackingConsumerStore{}
			api := &API{Store: store, Auth: auth.verifier}
			h := api.Handler()
			tok := auth.token(t, "agent", "bot-sub", "send history")
			rec := serve(t, h, rt.method, rt.path, tok, rt.body)
			if rec.Code != http.StatusForbidden || decodeError(t, rec) != "scope_denied" {
				t.Fatalf("%s: status=%d body=%s, want 403 scope_denied", rt.name, rec.Code, rec.Body.String())
			}
			if store.called.Load() {
				t.Fatalf("%s: store invoked despite missing scope", rt.name)
			}
		}
	})

	t.Run("agent_with_scope_passes_auth_and_validates_uuid", func(t *testing.T) {
		for _, rt := range badRoutes {
			store := &trackingConsumerStore{}
			api := &API{Store: store, Auth: auth.verifier}
			h := api.Handler()
			tok := auth.token(t, "agent", "bot-sub", "events:consume")
			rec := serve(t, h, rt.method, rt.path, tok, rt.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400 (body=%s)", rt.name, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("%s: error = %q, want invalid_request", rt.name, got)
			}
			if store.called.Load() {
				t.Fatalf("%s: store invoked despite invalid request", rt.name)
			}
		}
	})

	t.Run("unprotectable_or_missing_credential", func(t *testing.T) {
		api := &API{Store: &fakeStore{}, Auth: auth.verifier}
		h := api.Handler()
		rec := serve(t, h, http.MethodGet, "/v1/subscriptions", "", "")
		expectAPIError(t, rec, http.StatusUnauthorized, "invalid_credential")
	})
}

func TestSubscriptionRouteHappyPathsAndBodyValidation(t *testing.T) {
	auth := newTestAuth(t)
	tok := auth.token(t, "agent", "bot-sub", "events:consume")

	t.Run("create_and_idempotent_replay", func(t *testing.T) {
		var gotInput storage.SubscriptionCreate
		var calls int
		api := &API{
			Store: &fakeStore{
				createSubscriptionFn: func(_ context.Context, app string, actor identity.Principal, input storage.SubscriptionCreate) (storage.Subscription, bool, error) {
					calls++
					if app != "test-app" || actor != (identity.Principal{Kind: "agent", Subject: "bot-sub"}) {
						t.Errorf("unexpected create scope app=%q actor=%+v", app, actor)
					}
					gotInput = input
					return storage.Subscription{ID: testSubscriptionID, Name: input.Name, Principal: actor.ID(), ScopeKind: input.ScopeKind, EventTypes: input.EventTypes, StartMode: input.StartMode}, calls == 1, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		rec := serve(t, h, http.MethodPost, "/v1/subscriptions", tok, `{}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("first create status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotInput.Name != "default" || gotInput.ScopeKind != "member" || gotInput.StartMode != "head" ||
			len(gotInput.EventTypes) != 5 || gotInput.MaxAttempts != nil || gotInput.DefaultVisibilityMs != nil {
			t.Fatalf("defaults input = %+v", gotInput)
		}
		var sub storage.Subscription
		if err := json.Unmarshal(rec.Body.Bytes(), &sub); err != nil || sub.ID != testSubscriptionID {
			t.Fatalf("create response = %s (err=%v)", rec.Body.String(), err)
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions", tok, `{}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("replay create status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("create_explicit_fields_and_conflict", func(t *testing.T) {
		var gotInput storage.SubscriptionCreate
		api := &API{
			Store: &fakeStore{
				createSubscriptionFn: func(_ context.Context, _ string, actor identity.Principal, input storage.SubscriptionCreate) (storage.Subscription, bool, error) {
					gotInput = input
					if input.Name == "conflict" {
						return storage.Subscription{}, false, storage.ErrConflict
					}
					return storage.Subscription{ID: testSubscriptionID, Name: input.Name, Principal: actor.ID(), ScopeKind: input.ScopeKind, EventTypes: input.EventTypes, StartMode: input.StartMode}, true, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		body := `{"name":"named","scope_kind":"member","event_types":["message.created.v1","member.added.v1"],"start_mode":"join_floor","max_attempts":3,"default_visibility_ms":5000}`
		rec := serve(t, h, http.MethodPost, "/v1/subscriptions", tok, body)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotInput.Name != "named" || gotInput.ScopeKind != "member" || gotInput.StartMode != "join_floor" ||
			len(gotInput.EventTypes) != 2 || gotInput.MaxAttempts == nil || *gotInput.MaxAttempts != 3 ||
			gotInput.DefaultVisibilityMs == nil || *gotInput.DefaultVisibilityMs != 5000 {
			t.Fatalf("input = %+v", gotInput)
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions", tok, `{"name":"conflict"}`)
		expectAPIError(t, rec, http.StatusConflict, "key_conflict")
	})

	t.Run("create_strict_json_and_value_validation", func(t *testing.T) {
		store := &trackingConsumerStore{}
		api := &API{Store: store, Auth: auth.verifier}
		h := api.Handler()
		oversized := `{"name":"` + strings.Repeat("a", 66000) + `"}`
		cases := []string{
			`{"principal":"agent:other"}`,
			`{"name":"a","name":"b"}`,
			`{"name":null}`,
			`{"event_types":null}`,
			`{"max_attempts":null}`,
			`{"name":""}`,
			`{"name":"bad name"}`,
			`{"scope_kind":"app"}`,
			`{"scope_kind":""}`,
			`{"event_types":[]}`,
			`{"event_types":["unknown.event.v1"]}`,
			`{"event_types":["message.created.v1","message.created.v1"]}`,
			`{"start_mode":"tail"}`,
			`{"start_mode":""}`,
			`{"max_attempts":0}`,
			`{"max_attempts":21}`,
			`{"default_visibility_ms":999}`,
			`{"default_visibility_ms":300001}`,
			`{} {"extra":1}`,
			`[]`,
			`null`,
			``,
			oversized,
		}
		for _, body := range cases {
			rec := serve(t, h, http.MethodPost, "/v1/subscriptions", tok, body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q: status = %d, want 400 (body=%s)", body, rec.Code, rec.Body.String())
			}
			if got := decodeError(t, rec); got != "invalid_request" {
				t.Fatalf("body %q: error = %q", body, got)
			}
		}
		if store.called.Load() {
			t.Fatal("store invoked despite invalid create body")
		}
	})

	t.Run("list_rejects_query_and_normalizes_empty", func(t *testing.T) {
		var gotApp string
		var gotActor identity.Principal
		api := &API{
			Store: &fakeStore{
				listSubscriptionsFn: func(_ context.Context, app string, actor identity.Principal) ([]storage.Subscription, error) {
					gotApp, gotActor = app, actor
					return nil, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		rec := serve(t, h, http.MethodGet, "/v1/subscriptions", tok, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if got := strings.TrimSpace(rec.Body.String()); got != `{"subscriptions":[]}` {
			t.Fatalf("body = %q", got)
		}
		if gotApp != "test-app" || gotActor != (identity.Principal{Kind: "agent", Subject: "bot-sub"}) {
			t.Fatalf("list scope app=%q actor=%+v", gotApp, gotActor)
		}
		for _, path := range []string{"/v1/subscriptions?limit=1", "/v1/subscriptions?x=", "/v1/subscriptions?x=1&x=2", "/v1/subscriptions?%ZZ=1"} {
			rec = serve(t, h, http.MethodGet, path, tok, "")
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
		}
	})

	t.Run("get_rejects_query_and_returns_subscription", func(t *testing.T) {
		var gotSubID string
		api := &API{
			Store: &fakeStore{
				getSubscriptionFn: func(_ context.Context, app, subID string, actor identity.Principal) (storage.Subscription, error) {
					gotSubID = subID
					return storage.Subscription{ID: subID, Principal: actor.ID(), ScopeKind: "member", TrimSeq: 4, ScanSeq: 7, AckSeq: 5, LastEventSeq: 9, CursorExpired: true}, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		rec := serve(t, h, http.MethodGet, "/v1/subscriptions/"+testSubscriptionID, tok, "")
		if rec.Code != http.StatusOK || gotSubID != testSubscriptionID {
			t.Fatalf("status=%d subID=%q body=%s", rec.Code, gotSubID, rec.Body.String())
		}
		for _, want := range []string{`"trim_seq":4`, `"scan_seq":7`, `"ack_seq":5`, `"last_event_seq":9`, `"cursor_expired":true`} {
			if !strings.Contains(rec.Body.String(), want) {
				t.Fatalf("get response missing %q: %s", want, rec.Body.String())
			}
		}
		rec = serve(t, h, http.MethodGet, "/v1/subscriptions/"+testSubscriptionID+"?limit=1", tok, "")
		expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
	})

	t.Run("delete_requires_empty_body", func(t *testing.T) {
		var gotSubID string
		api := &API{
			Store: &fakeStore{
				deleteSubscriptionFn: func(_ context.Context, app, subID string, actor identity.Principal) error {
					gotSubID = subID
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/delete", tok, "")
		if rec.Code != http.StatusNoContent || gotSubID != testSubscriptionID {
			t.Fatalf("status=%d subID=%q body=%s", rec.Code, gotSubID, rec.Body.String())
		}
		for _, body := range []string{`{}`, ` `, `{"x":1}`} {
			rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/delete", tok, body)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
		}
	})

	t.Run("lease_body_and_response", func(t *testing.T) {
		var gotOpts storage.LeaseOptions
		api := &API{
			Store: &fakeStore{
				leaseDeliveriesFn: func(_ context.Context, app, subID string, actor identity.Principal, opts storage.LeaseOptions) (storage.LeaseResult, error) {
					gotOpts = opts
					return storage.LeaseResult{
						Deliveries: []storage.LeasedDelivery{{
							EventID: testEventID, EventSeq: 1, EventType: "message.created.v1",
							ConversationID: testRoomID, ConversationKind: "group", Sequence: 3,
							TargetPrincipal: "agent:bot-sub", CreatedAt: "2026-12-04T00:00:00.000000Z",
							AttemptCount: 1, LeaseToken: testLeaseToken, LeasedUntil: "2026-12-04T00:00:30.000000Z",
						}},
						ScanSeq: 2, AckSeq: 1, LastEventSeq: 4, HasMore: true,
					}, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/lease", tok, `{}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotOpts != (storage.LeaseOptions{}) {
			t.Fatalf("default opts = %+v", gotOpts)
		}
		for _, want := range []string{`"has_more":true`, `"event_id":"` + testEventID + `"`, `"lease_token":"` + testLeaseToken + `"`} {
			if !strings.Contains(rec.Body.String(), want) {
				t.Fatalf("lease response missing %q: %s", want, rec.Body.String())
			}
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/lease", tok, `{"limit":50,"visibility_ms":300000}`)
		if rec.Code != http.StatusOK || gotOpts.MaxEvents != 50 || gotOpts.VisibilityMs != 300000 {
			t.Fatalf("explicit opts status=%d opts=%+v", rec.Code, gotOpts)
		}
		for _, body := range []string{
			`{"limit":0}`, `{"limit":51}`, `{"visibility_ms":999}`, `{"visibility_ms":300001}`,
			`{"unknown":1}`, `{"limit":1,"limit":2}`, `{"limit":null}`, `{"visibility_ms":null}`, ``, `[]`,
		} {
			rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/lease", tok, body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q: status=%d body=%s", body, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("ack_body_and_response", func(t *testing.T) {
		var gotItems []storage.AckItem
		api := &API{
			Store: &fakeStore{
				ackDeliveriesFn: func(_ context.Context, app, subID string, actor identity.Principal, items []storage.AckItem) (storage.AckResult, error) {
					gotItems = items
					return storage.AckResult{Results: []storage.AckItemResult{{EventID: items[0].EventID, Status: "acked"}}, AckSeq: 9}, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		body := `{"items":[{"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `"}]}`
		rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/ack", tok, body)
		if rec.Code != http.StatusOK || len(gotItems) != 1 || gotItems[0].EventID != testEventID {
			t.Fatalf("status=%d items=%+v body=%s", rec.Code, gotItems, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"ack_seq":9`) || !strings.Contains(rec.Body.String(), `"status":"acked"`) {
			t.Fatalf("ack response = %s", rec.Body.String())
		}
		dup := `{"items":[{"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `"},{"event_id":"` + strings.ToUpper(testEventID) + `","lease_token":"` + testLeaseToken + `"}]}`
		unique := func(n int) string {
			items := make([]string, n)
			for i := range n {
				items[i] = `{"event_id":"` + fmtUUID(i) + `","lease_token":"` + testLeaseToken + `"}`
			}
			return `{"items":[` + strings.Join(items, ",") + `]}`
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/ack", tok, unique(100))
		if rec.Code != http.StatusOK || len(gotItems) != 100 {
			t.Fatalf("100 items status=%d items=%d body=%s", rec.Code, len(gotItems), rec.Body.String())
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/ack", tok, unique(101))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("101 items status=%d body=%s", rec.Code, rec.Body.String())
		}
		for _, bad := range []string{
			`{}`, `{"items":[]}`, `{"items":null}`, dup,
			`{"items":[{"event_id":"not-a-uuid","lease_token":"` + testLeaseToken + `"}]}`,
			`{"items":[{"event_id":"` + testEventID + `","lease_token":"not-a-uuid"}]}`,
			`{"items":[{"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `","extra":1}]}`,
			`{"items":[{"event_id":"` + testEventID + `","lease_token":null}]}`,
			`{"items":[{"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `"}]} {"x":1}`,
		} {
			rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/ack", tok, bad)
			if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
				t.Fatalf("body %q: status=%d body=%s", bad, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("nack_body_defaults_and_response", func(t *testing.T) {
		var gotInput storage.NackInput
		api := &API{
			Store: &fakeStore{
				nackDeliveryFn: func(_ context.Context, app, subID string, actor identity.Principal, input storage.NackInput) (storage.NackResult, error) {
					gotInput = input
					return storage.NackResult{EventID: input.EventID, State: "pending", NextAttemptAt: "2026-12-04T00:00:05.000000Z", AckSeq: 3}, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		base := `"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `"`
		rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/nack", tok, `{`+base+`}`)
		if rec.Code != http.StatusOK || gotInput.Action != "retry" || gotInput.RetryAfterMs != nil || gotInput.ErrorCode != "" {
			t.Fatalf("default nack status=%d input=%+v body=%s", rec.Code, gotInput, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"state":"pending"`) || !strings.Contains(rec.Body.String(), `"next_attempt_at":"2026-12-04T00:00:05.000000Z"`) {
			t.Fatalf("nack response = %s", rec.Body.String())
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/nack", tok,
			`{`+base+`,"action":"retry","retry_after_ms":1500,"error_code":"handler.timeout-1"}`)
		if rec.Code != http.StatusOK || gotInput.Action != "retry" || gotInput.RetryAfterMs == nil || *gotInput.RetryAfterMs != 1500 || gotInput.ErrorCode != "handler.timeout-1" {
			t.Fatalf("retry nack status=%d input=%+v", rec.Code, gotInput)
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/nack", tok, `{`+base+`,"action":"quarantine"}`)
		if rec.Code != http.StatusOK || gotInput.Action != "quarantine" {
			t.Fatalf("quarantine nack status=%d input=%+v", rec.Code, gotInput)
		}
		for _, bad := range []string{
			`{` + base + `,"action":"drop"}`,
			`{` + base + `,"action":null}`,
			`{` + base + `,"action":"quarantine","retry_after_ms":10}`,
			`{` + base + `,"retry_after_ms":-1}`,
			`{` + base + `,"retry_after_ms":300001}`,
			`{` + base + `,"error_code":"BAD CODE"}`,
			`{` + base + `,"error_code":null}`,
			`{` + base + `,"extra":1}`,
			`{"lease_token":"` + testLeaseToken + `"}`,
			`{"event_id":"not-a-uuid","lease_token":"` + testLeaseToken + `"}`,
			`{"event_id":"` + testEventID + `","lease_token":"not-a-uuid"}`,
			`{} {"x":1}`,
		} {
			rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/nack", tok, bad)
			if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
				t.Fatalf("body %q: status=%d body=%s", bad, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("extend_body_defaults_and_response", func(t *testing.T) {
		var gotInput storage.ExtendInput
		var getCalls int
		api := &API{
			Store: &fakeStore{
				getSubscriptionFn: func(_ context.Context, app, subID string, actor identity.Principal) (storage.Subscription, error) {
					getCalls++
					return storage.Subscription{ID: subID, DefaultVisibilityMs: 45000}, nil
				},
				extendDeliveryFn: func(_ context.Context, app, subID string, actor identity.Principal, input storage.ExtendInput) (storage.ExtendResult, error) {
					gotInput = input
					return storage.ExtendResult{EventID: input.EventID, LeasedUntil: "2026-12-04T00:00:45.000000Z"}, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		base := `"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `"`
		rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/extend", tok, `{`+base+`}`)
		if rec.Code != http.StatusOK || getCalls != 1 || gotInput.VisibilityMs != 45000 {
			t.Fatalf("default extend status=%d getCalls=%d input=%+v body=%s", rec.Code, getCalls, gotInput, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"leased_until":"2026-12-04T00:00:45.000000Z"`) {
			t.Fatalf("extend response = %s", rec.Body.String())
		}
		rec = serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/extend", tok, `{`+base+`,"visibility_ms":7000}`)
		if rec.Code != http.StatusOK || getCalls != 1 || gotInput.VisibilityMs != 7000 {
			t.Fatalf("explicit extend status=%d getCalls=%d input=%+v", rec.Code, getCalls, gotInput)
		}
		for _, bad := range []string{
			`{` + base + `,"visibility_ms":999}`,
			`{` + base + `,"visibility_ms":300001}`,
			`{` + base + `,"visibility_ms":null}`,
			`{` + base + `,"extra":1}`,
			`{"lease_token":"` + testLeaseToken + `"}`,
			`{"event_id":"not-a-uuid","lease_token":"` + testLeaseToken + `"}`,
		} {
			rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/extend", tok, bad)
			if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
				t.Fatalf("body %q: status=%d body=%s", bad, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("quarantine_query_and_response", func(t *testing.T) {
		var gotCursor string
		var gotLimit int
		api := &API{
			Store: &fakeStore{
				listQuarantineFn: func(_ context.Context, app, subID string, actor identity.Principal, cursor string, limit int) (storage.QuarantinePage, error) {
					gotCursor, gotLimit = cursor, limit
					return storage.QuarantinePage{Items: []storage.QuarantinedDelivery{{
						EventID: testEventID, EventSeq: 4, EventType: "message.created.v1",
						ConversationID: testRoomID, ConversationKind: "group", Sequence: 2,
						AttemptCount: 5, RequeueCount: 0, LastErrorCode: "lease_timeout_exhausted",
						EventCreatedAt: "2026-12-04T00:00:00.000000Z", QuarantinedAt: "2026-12-04T00:01:00.000000Z",
					}}, NextCursor: "next-page"}, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		rec := serve(t, h, http.MethodGet, "/v1/subscriptions/"+testSubscriptionID+"/quarantine", tok, "")
		if rec.Code != http.StatusOK || gotCursor != "" || gotLimit != 50 {
			t.Fatalf("default quarantine status=%d cursor=%q limit=%d body=%s", rec.Code, gotCursor, gotLimit, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"next_cursor":"next-page"`) || !strings.Contains(rec.Body.String(), `"last_error_code":"lease_timeout_exhausted"`) {
			t.Fatalf("quarantine response = %s", rec.Body.String())
		}
		rec = serve(t, h, http.MethodGet, "/v1/subscriptions/"+testSubscriptionID+"/quarantine?limit=100&cursor=abc_DEF-123", tok, "")
		if rec.Code != http.StatusOK || gotCursor != "abc_DEF-123" || gotLimit != 100 {
			t.Fatalf("explicit quarantine status=%d cursor=%q limit=%d", rec.Code, gotCursor, gotLimit)
		}
		longCursor := strings.Repeat("a", 257)
		for _, query := range []string{
			"?limit=0", "?limit=101", "?limit=05", "?limit=abc", "?cursor=", "?cursor=" + longCursor,
			"?unknown=1", "?limit=10&limit=20", "?cursor=a&cursor=b", "?limit=10&extra=1", "?%ZZ=1",
		} {
			rec := serve(t, h, http.MethodGet, "/v1/subscriptions/"+testSubscriptionID+"/quarantine"+query, tok, "")
			if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
				t.Fatalf("query %q: status=%d body=%s", query, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("requeue_empty_body", func(t *testing.T) {
		var gotSubID, gotEventID string
		api := &API{
			Store: &fakeStore{
				requeueDeliveryFn: func(_ context.Context, app, subID, eventID string, actor identity.Principal) error {
					gotSubID, gotEventID = subID, eventID
					return nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		path := "/v1/subscriptions/" + testSubscriptionID + "/quarantine/" + testEventID + "/requeue"
		rec := serve(t, h, http.MethodPost, path, tok, "")
		if rec.Code != http.StatusNoContent || gotSubID != testSubscriptionID || gotEventID != testEventID {
			t.Fatalf("status=%d ids=%q/%q body=%s", rec.Code, gotSubID, gotEventID, rec.Body.String())
		}
		for _, body := range []string{`{}`, ` `, `{"event_id":"x"}`} {
			rec = serve(t, h, http.MethodPost, path, tok, body)
			expectAPIError(t, rec, http.StatusBadRequest, "invalid_request")
		}
	})

	t.Run("reset_body_and_response", func(t *testing.T) {
		var gotMode string
		api := &API{
			Store: &fakeStore{
				resetSubscriptionFn: func(_ context.Context, app, subID string, actor identity.Principal, startMode string) (storage.Subscription, error) {
					gotMode = startMode
					return storage.Subscription{ID: subID, Principal: actor.ID(), ScopeKind: "member", StartMode: startMode, ScanSeq: 10, AckSeq: 10}, nil
				},
			},
			Auth: auth.verifier,
		}
		h := api.Handler()
		for _, mode := range []string{"head", "join_floor"} {
			rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/reset", tok, `{"start_mode":"`+mode+`"}`)
			if rec.Code != http.StatusOK || gotMode != mode {
				t.Fatalf("mode=%q status=%d gotMode=%q body=%s", mode, rec.Code, gotMode, rec.Body.String())
			}
		}
		for _, bad := range []string{`{}`, `{"start_mode":null}`, `{"start_mode":""}`, `{"start_mode":"tail"}`, `{"start_mode":"head","extra":1}`, ``, `[]`} {
			rec := serve(t, h, http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/reset", tok, bad)
			if rec.Code != http.StatusBadRequest || decodeError(t, rec) != "invalid_request" {
				t.Fatalf("body %q: status=%d body=%s", bad, rec.Code, rec.Body.String())
			}
		}
	})
}

func fmtUUID(n int) string {
	const hex = "0123456789abcdef"
	out := []byte("00000000-0000-4000-8000-000000000000")
	pos := []int{0, 1, 2, 3, 4, 5, 6, 7}
	for i := 0; i < 8; i++ {
		out[pos[i]] = hex[(n>>(4*(7-i)))&0xf]
	}
	// vary the tail as well so duplicate checks cannot collide
	out[35] = hex[n%16]
	return string(out)
}

func TestSubscriptionErrorMappingAndLogSanitization(t *testing.T) {
	auth := newTestAuth(t)
	logs := captureLogs(t)
	tok := auth.token(t, "agent", "secret-agent-subject", "events:consume")

	var errToReturn error
	api := &API{
		Store: &fakeStore{
			getSubscriptionFn: func(context.Context, string, string, identity.Principal) (storage.Subscription, error) {
				return storage.Subscription{}, errToReturn
			},
			deleteSubscriptionFn: func(context.Context, string, string, identity.Principal) error {
				return errToReturn
			},
			leaseDeliveriesFn: func(context.Context, string, string, identity.Principal, storage.LeaseOptions) (storage.LeaseResult, error) {
				return storage.LeaseResult{}, errToReturn
			},
			nackDeliveryFn: func(context.Context, string, string, identity.Principal, storage.NackInput) (storage.NackResult, error) {
				return storage.NackResult{}, errToReturn
			},
			extendDeliveryFn: func(context.Context, string, string, identity.Principal, storage.ExtendInput) (storage.ExtendResult, error) {
				return storage.ExtendResult{}, errToReturn
			},
			listQuarantineFn: func(context.Context, string, string, identity.Principal, string, int) (storage.QuarantinePage, error) {
				return storage.QuarantinePage{}, errToReturn
			},
			requeueDeliveryFn: func(context.Context, string, string, string, identity.Principal) error {
				return errToReturn
			},
			resetSubscriptionFn: func(context.Context, string, string, identity.Principal, string) (storage.Subscription, error) {
				return storage.Subscription{}, errToReturn
			},
		},
		Auth: auth.verifier,
	}
	h := api.Handler()
	base := "/v1/subscriptions/" + testSubscriptionID
	type route struct{ name, method, path, body string }
	routes := []route{
		{"get_subscription", http.MethodGet, base, ""},
		{"delete_subscription", http.MethodPost, base + "/delete", ""},
		{"lease_deliveries", http.MethodPost, base + "/lease", `{}`},
		{"nack_delivery", http.MethodPost, base + "/nack", `{"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `"}`},
		{"extend_delivery", http.MethodPost, base + "/extend", `{"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `","visibility_ms":5000}`},
		{"list_quarantine", http.MethodGet, base + "/quarantine", ""},
		{"requeue_delivery", http.MethodPost, base + "/quarantine/" + testEventID + "/requeue", ""},
		{"reset_subscription", http.MethodPost, base + "/reset", `{"start_mode":"head"}`},
	}
	secretRaw := "raw-storage-secret-dsn-and-id-" + testSubscriptionID
	var combined strings.Builder
	for _, rt := range routes {
		// 404 unavailable
		errToReturn = storage.ErrHidden
		logs.Reset()
		rec := serve(t, h, rt.method, rt.path, tok, rt.body)
		combined.WriteString(logs.String())
		expectAPIError(t, rec, http.StatusNotFound, "unavailable")
		entry := parseLogEntry(t, logs.String())
		if entry["operation"] != rt.name || entry["outcome"] != "unavailable" || entry["status"] != float64(404) {
			t.Fatalf("%s unexpected 404 log: %+v", rt.name, entry)
		}
		// 503 storage unavailable
		errToReturn = errors.New(secretRaw)
		logs.Reset()
		rec = serve(t, h, rt.method, rt.path, tok, rt.body)
		combined.WriteString(logs.String())
		expectAPIError(t, rec, http.StatusServiceUnavailable, "storage_unavailable")
		entry = parseLogEntry(t, logs.String())
		if entry["operation"] != rt.name || entry["outcome"] != "storage_unavailable" || entry["status"] != float64(503) || entry["category"] != "storage_error" {
			t.Fatalf("%s unexpected 503 log: %+v", rt.name, entry)
		}
	}

	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
		route  route
	}{
		{"lease_lost_nack", storage.ErrLeaseLost, http.StatusConflict, "lease_lost", routes[3]},
		{"lease_lost_extend", storage.ErrLeaseLost, http.StatusConflict, "lease_lost", routes[4]},
		{"not_quarantined", storage.ErrNotQuarantined, http.StatusConflict, "not_quarantined", routes[6]},
		{"cursor_expired", storage.ErrCursorExpired, http.StatusGone, "cursor_expired", routes[2]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errToReturn = tc.err
			logs.Reset()
			rec := serve(t, h, tc.route.method, tc.route.path, tok, tc.route.body)
			expectAPIError(t, rec, tc.status, tc.code)
			entry := parseLogEntry(t, logs.String())
			if entry["operation"] != tc.route.name || entry["outcome"] != tc.code || entry["status"] != float64(tc.status) {
				t.Fatalf("unexpected log: %+v", entry)
			}
		})
	}

	// Count client errors on /metrics after the mapping above.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, "# HELP messaging_client_errors_total Total client request errors returning 400, 404, 405, 409, or 410.\n") {
		t.Fatalf("client errors HELP not updated:\n%s", body)
	}
	for _, want := range []string{
		"messaging_client_errors_total 12\n", // 8 routes * 404 + 4 mapped conflicts/gone
		"messaging_consumer_cursor_expired_total 1\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
	for _, forbidden := range []string{tok, testSubscriptionID, testEventID, testLeaseToken, "secret-agent-subject", secretRaw, "test-app"} {
		if strings.Contains(combined.String(), forbidden) {
			t.Fatalf("logs leaked %q: %s", forbidden, combined.String())
		}
	}
}

func TestSubscriptionCORS(t *testing.T) {
	auth := newTestAuth(t)
	agentTok := auth.token(t, "agent", "bot-sub", "events:consume")
	serviceTok := auth.token(t, "service", "svc-sub", "events:consume")
	api := &API{
		Store: &fakeStore{
			leaseDeliveriesFn: func(context.Context, string, string, identity.Principal, storage.LeaseOptions) (storage.LeaseResult, error) {
				return storage.LeaseResult{}, storage.ErrCursorExpired
			},
		},
		Auth:           auth.verifier,
		AllowedOrigins: []string{testAllowedOrigin},
	}
	h := api.Handler()

	t.Run("preflight_allowed_origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "/v1/subscriptions/"+testSubscriptionID+"/lease", nil)
		req.Header.Set("Origin", testAllowedOrigin)
		req.Header.Set("Access-Control-Request-Method", http.MethodPost)
		req.Header.Set("Access-Control-Request-Headers", "authorization, content-type")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("preflight status = %d, want 204", rec.Code)
		}
		if rec.Header().Get("Access-Control-Allow-Origin") != testAllowedOrigin ||
			!strings.Contains(rec.Header().Get("Access-Control-Allow-Methods"), "GET") ||
			!strings.Contains(rec.Header().Get("Access-Control-Allow-Methods"), "POST") ||
			rec.Header().Get("Access-Control-Allow-Headers") != "Authorization, Content-Type, Accept" {
			t.Fatalf("unexpected preflight headers: %v", rec.Header())
		}
		if rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("preflight Cache-Control = %q", rec.Header().Get("Cache-Control"))
		}
	})

	t.Run("allowed_origin_on_success_and_errors", func(t *testing.T) {
		// 200 list
		req := httptest.NewRequest(http.MethodGet, "/v1/subscriptions", nil)
		req.Header.Set("Origin", testAllowedOrigin)
		req.Header.Set("Authorization", "Bearer "+agentTok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != testAllowedOrigin {
			t.Fatalf("list status=%d headers=%v", rec.Code, rec.Header())
		}
		// 410 cursor_expired
		req = httptest.NewRequest(http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/lease", strings.NewReader(`{}`))
		req.Header.Set("Origin", testAllowedOrigin)
		req.Header.Set("Authorization", "Bearer "+agentTok)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusGone || decodeError(t, rec) != "cursor_expired" {
			t.Fatalf("lease status=%d body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Access-Control-Allow-Origin") != testAllowedOrigin || !corsVaryContains(rec, "Origin") {
			t.Fatalf("410 missing CORS headers: %v", rec.Header())
		}
		// 403 auth denial
		req = httptest.NewRequest(http.MethodGet, "/v1/subscriptions", nil)
		req.Header.Set("Origin", testAllowedOrigin)
		req.Header.Set("Authorization", "Bearer "+serviceTok)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || decodeError(t, rec) != "scope_denied" {
			t.Fatalf("service status=%d body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Access-Control-Allow-Origin") != testAllowedOrigin {
			t.Fatalf("403 missing CORS headers: %v", rec.Header())
		}
	})

	t.Run("disallowed_origin_rejected_even_with_error_route", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/subscriptions/"+testSubscriptionID+"/lease", strings.NewReader(`{}`))
		req.Header.Set("Origin", testForbiddenOrigin)
		req.Header.Set("Authorization", "Bearer "+agentTok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || decodeError(t, rec) != "forbidden" {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("disallowed origin received ACAO: %v", rec.Header())
		}
		req = httptest.NewRequest(http.MethodGet, "/v1/subscriptions", nil)
		req.Header.Set("Origin", testForbiddenOrigin)
		req.Header.Set("Authorization", "Bearer "+agentTok)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		expectAPIError(t, rec, http.StatusForbidden, "forbidden")
	})
}

func TestSubscriptionLabelFreeMetrics(t *testing.T) {
	auth := newTestAuth(t)
	tok := auth.token(t, "agent", "secret-agent-subject", "events:consume")
	var statsCalls atomic.Int64
	stats := storage.ConsumerStats{
		Subscriptions: 2, UnsequencedEvents: 3, LagEvents: 4, OldestPendingAgeSeconds: 12.5,
		ActiveLeases: 5, QuarantinedEvents: 6, ExpiredSubscriptions: 1,
	}
	var leaseStep int
	api := &API{
		Store: &fakeStore{
			leaseDeliveriesFn: func(context.Context, string, string, identity.Principal, storage.LeaseOptions) (storage.LeaseResult, error) {
				leaseStep++
				if leaseStep == 1 {
					return storage.LeaseResult{
						Deliveries:           []storage.LeasedDelivery{{EventID: testEventID}},
						ReclaimedRetry:       2,
						ReclaimedQuarantined: 1,
						RevokedCount:         3,
						DeletedCount:         4,
					}, nil
				}
				return storage.LeaseResult{}, storage.ErrCursorExpired
			},
		},
		Auth: auth.verifier,
		ConsumerStatsFunc: func(ctx context.Context) (storage.ConsumerStats, error) {
			statsCalls.Add(1)
			if _, ok := ctx.Deadline(); !ok {
				t.Error("unbounded consumer stats query")
			}
			return stats, nil
		},
	}
	h := api.Handler()
	base := "/v1/subscriptions/" + testSubscriptionID

	// Drive every operation at least once.
	if rec := serve(t, h, http.MethodPost, "/v1/subscriptions", tok, `{}`); rec.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodGet, "/v1/subscriptions", tok, ""); rec.Code != http.StatusOK {
		t.Fatalf("list status=%d", rec.Code)
	}
	if rec := serve(t, h, http.MethodGet, base, tok, ""); rec.Code != http.StatusOK {
		t.Fatalf("get status=%d", rec.Code)
	}
	if rec := serve(t, h, http.MethodPost, base+"/delete", tok, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete status=%d", rec.Code)
	}
	if rec := serve(t, h, http.MethodPost, base+"/lease", tok, `{}`); rec.Code != http.StatusOK {
		t.Fatalf("lease status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodPost, base+"/lease", tok, `{}`); rec.Code != http.StatusGone {
		t.Fatalf("expired lease status=%d body=%s", rec.Code, rec.Body.String())
	}
	ackBody := `{"items":[{"event_id":"` + testEventID + `","lease_token":"` + testLeaseToken + `"}]}`
	if rec := serve(t, h, http.MethodPost, base+"/ack", tok, ackBody); rec.Code != http.StatusOK {
		t.Fatalf("ack status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodPost, base+"/nack", tok, `{"event_id":"`+testEventID+`","lease_token":"`+testLeaseToken+`"}`); rec.Code != http.StatusOK {
		t.Fatalf("nack status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodPost, base+"/extend", tok, `{"event_id":"`+testEventID+`","lease_token":"`+testLeaseToken+`","visibility_ms":5000}`); rec.Code != http.StatusOK {
		t.Fatalf("extend status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodGet, base+"/quarantine?limit=10", tok, ""); rec.Code != http.StatusOK {
		t.Fatalf("quarantine status=%d", rec.Code)
	}
	if rec := serve(t, h, http.MethodPost, base+"/quarantine/"+testEventID+"/requeue", tok, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("requeue status=%d", rec.Code)
	}
	if rec := serve(t, h, http.MethodPost, base+"/reset", tok, `{"start_mode":"head"}`); rec.Code != http.StatusOK {
		t.Fatalf("reset status=%d", rec.Code)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if statsCalls.Load() != 1 {
		t.Fatalf("stats calls = %d, want 1", statsCalls.Load())
	}
	body := rec.Body.String()
	for _, want := range []string{
		"# HELP messaging_consumer_leases_total ",
		"# TYPE messaging_consumer_leases_total counter",
		"messaging_consumer_leases_total 1\n",
		"messaging_consumer_acks_total 1\n",
		"messaging_consumer_nacks_total 1\n",
		"messaging_consumer_extends_total 1\n",
		"messaging_consumer_reclaimed_retry_total 2\n",
		"messaging_consumer_reclaimed_quarantined_total 1\n",
		"messaging_consumer_revoked_total 3\n",
		"messaging_consumer_deleted_total 4\n",
		"messaging_consumer_requeued_total 1\n",
		"messaging_consumer_resets_total 1\n",
		"messaging_consumer_cursor_expired_total 1\n",
		"# HELP messaging_consumer_subscriptions ",
		"# TYPE messaging_consumer_subscriptions gauge",
		"messaging_consumer_subscriptions 2\n",
		"messaging_consumer_unsequenced_events 3\n",
		"messaging_consumer_lag_events 4\n",
		"messaging_consumer_oldest_pending_age_seconds 12.5\n",
		"messaging_consumer_active_leases 5\n",
		"messaging_consumer_quarantined_events 6\n",
		"messaging_consumer_expired_subscriptions 1\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "messaging_consumer_") && strings.Contains(line, "{") {
			t.Fatalf("consumer metric has labels: %s", line)
		}
	}
	for _, forbidden := range []string{tok, testSubscriptionID, testEventID, testLeaseToken, "secret-agent-subject", "test-app"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("/metrics leaked %q:\n%s", forbidden, body)
		}
	}

	// With no ConsumerStatsFunc hook, gauges remain zero and /metrics still works.
	nilAPI := &API{Store: &fakeStore{}, Auth: auth.verifier}
	nilRec := httptest.NewRecorder()
	nilAPI.Handler().ServeHTTP(nilRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if nilRec.Code != http.StatusOK || !strings.Contains(nilRec.Body.String(), "messaging_consumer_subscriptions 0\n") {
		t.Fatalf("nil stats hook /metrics = %d:\n%s", nilRec.Code, nilRec.Body.String())
	}
}

type observingConsumerContext struct {
	context.Context
	once   sync.Once
	joined chan struct{}
}

func (c *observingConsumerContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	return c.Context.Done()
}

func TestSubscriptionConsumerStatsSingleflightAndTimeout(t *testing.T) {
	auth := newTestAuth(t)
	t.Run("coalesces_concurrent_scrapes_and_survives_caller_cancel", func(t *testing.T) {
		var calls atomic.Int64
		started := make(chan struct{})
		release := make(chan struct{})
		api := &API{
			Store: &fakeStore{},
			Auth:  auth.verifier,
			ConsumerStatsFunc: func(ctx context.Context) (storage.ConsumerStats, error) {
				calls.Add(1)
				close(started)
				select {
				case <-ctx.Done():
					return storage.ConsumerStats{}, ctx.Err()
				case <-release:
				}
				return storage.ConsumerStats{Subscriptions: 9}, nil
			},
		}
		h := api.Handler()
		start := func(ctx context.Context) <-chan *httptest.ResponseRecorder {
			c := &observingConsumerContext{Context: ctx, joined: make(chan struct{})}
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequestWithContext(c, http.MethodGet, "/metrics", nil))
				done <- rec
			}()
			select {
			case <-c.joined:
			case <-time.After(time.Second):
				t.Fatal("scrape did not join shared stats read")
			}
			return done
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := start(ctx)
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("stats query did not start")
		}
		var remaining []<-chan *httptest.ResponseRecorder
		for range 4 {
			remaining = append(remaining, start(t.Context()))
		}
		cancel()
		select {
		case rec := <-first:
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("canceled scrape status = %d, want 503", rec.Code)
			}
		case <-time.After(time.Second):
			t.Fatal("canceled caller stuck")
		}
		close(release)
		for _, done := range remaining {
			rec := <-done
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "messaging_consumer_subscriptions 9\n") {
				t.Fatalf("coalesced scrape status=%d body=%s", rec.Code, rec.Body.String())
			}
		}
		if calls.Load() != 1 {
			t.Fatalf("stats query calls = %d, want 1", calls.Load())
		}
	})

	t.Run("stats_error_is_sanitized_and_bounded", func(t *testing.T) {
		logs := captureLogs(t)
		api := &API{
			Store: &fakeStore{},
			Auth:  auth.verifier,
			ConsumerStatsFunc: func(context.Context) (storage.ConsumerStats, error) {
				return storage.ConsumerStats{}, errors.New("postgres://secret@db/internal")
			},
		}
		rec := httptest.NewRecorder()
		api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		expectAPIError(t, rec, http.StatusServiceUnavailable, "storage_unavailable")
		entry := parseLogEntry(t, logs.String())
		if entry["operation"] != "consumer_stats" || entry["outcome"] != "error" || entry["category"] != "storage_error" {
			t.Fatalf("unexpected stats error log: %+v", entry)
		}
		if strings.Contains(logs.String(), "secret@db") {
			t.Fatalf("stats error log leaked raw error: %s", logs.String())
		}
	})

	t.Run("hung_stats_query_times_out_with_503", func(t *testing.T) {
		api := &API{
			Store: &fakeStore{},
			Auth:  auth.verifier,
			ConsumerStatsFunc: func(ctx context.Context) (storage.ConsumerStats, error) {
				<-ctx.Done()
				return storage.ConsumerStats{}, ctx.Err()
			},
		}
		start := time.Now()
		rec := httptest.NewRecorder()
		api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		elapsed := time.Since(start)
		expectAPIError(t, rec, http.StatusServiceUnavailable, "storage_unavailable")
		if elapsed < consumerStatsTimeout || elapsed > 2*time.Second {
			t.Fatalf("stats timeout elapsed = %s, want ~%s", elapsed, consumerStatsTimeout)
		}
	})
}
