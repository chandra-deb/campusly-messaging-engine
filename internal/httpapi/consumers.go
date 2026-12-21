package httpapi

import (
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/storage"
)

var (
	consumerNamePattern    = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	consumerErrorCodeRegex = regexp.MustCompile(`^[a-z0-9_.-]{1,64}$`)
)

var defaultConsumerEventTypes = []string{
	"conversation.deleted.v1",
	"member.added.v1",
	"member.removed.v1",
	"message.created.v1",
	"message.redacted.v1",
}

var supportedConsumerEventTypes = map[string]bool{
	"message.created.v1":      true,
	"message.redacted.v1":     true,
	"conversation.deleted.v1": true,
	"member.added.v1":         true,
	"member.removed.v1":       true,
}

func requireNoQuery(rawQuery string) error {
	q, err := url.ParseQuery(rawQuery)
	if err != nil || len(q) != 0 {
		return storage.ErrInvalid
	}
	return nil
}

func normalizeSubscription(sub storage.Subscription) storage.Subscription {
	if sub.EventTypes == nil {
		sub.EventTypes = []string{}
	}
	return sub
}

type createSubscriptionRequest struct {
	Name                *string   `json:"name,omitempty"`
	ScopeKind           *string   `json:"scope_kind,omitempty"`
	EventTypes          *[]string `json:"event_types,omitempty"`
	StartMode           *string   `json:"start_mode,omitempty"`
	MaxAttempts         *int      `json:"max_attempts,omitempty"`
	DefaultVisibilityMs *int      `json:"default_visibility_ms,omitempty"`
}

func (a *API) createSubscription(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req createSubscriptionRequest
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	input := storage.SubscriptionCreate{
		Name:       "default",
		ScopeKind:  "member",
		EventTypes: append([]string(nil), defaultConsumerEventTypes...),
		StartMode:  "head",
	}
	if req.Name != nil {
		input.Name = *req.Name
	}
	if !consumerNamePattern.MatchString(input.Name) {
		return 0, storage.ErrInvalid
	}
	if req.ScopeKind != nil {
		if *req.ScopeKind != "member" {
			return 0, storage.ErrInvalid
		}
		input.ScopeKind = *req.ScopeKind
	}
	if req.EventTypes != nil {
		if len(*req.EventTypes) < 1 || len(*req.EventTypes) > len(defaultConsumerEventTypes) {
			return 0, storage.ErrInvalid
		}
		seen := make(map[string]bool, len(*req.EventTypes))
		for _, eventType := range *req.EventTypes {
			if !supportedConsumerEventTypes[eventType] || seen[eventType] {
				return 0, storage.ErrInvalid
			}
			seen[eventType] = true
		}
		input.EventTypes = append([]string(nil), (*req.EventTypes)...)
	}
	if req.StartMode != nil {
		if *req.StartMode != "head" && *req.StartMode != "join_floor" {
			return 0, storage.ErrInvalid
		}
		input.StartMode = *req.StartMode
	}
	if req.MaxAttempts != nil {
		if *req.MaxAttempts < 1 || *req.MaxAttempts > 20 {
			return 0, storage.ErrInvalid
		}
		v := *req.MaxAttempts
		input.MaxAttempts = &v
	}
	if req.DefaultVisibilityMs != nil {
		if *req.DefaultVisibilityMs < 1000 || *req.DefaultVisibilityMs > 300000 {
			return 0, storage.ErrInvalid
		}
		v := *req.DefaultVisibilityMs
		input.DefaultVisibilityMs = &v
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	sub, created, err := a.Store.CreateSubscription(r.Context(), c.App, c.Principal(), input)
	if err != nil {
		return 0, err
	}
	sub = normalizeSubscription(sub)
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	write(w, status, sub)
	return status, nil
}

func (a *API) listSubscriptions(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireNoQuery(r.URL.RawQuery); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	subs, err := a.Store.ListSubscriptions(r.Context(), c.App, c.Principal())
	if err != nil {
		return 0, err
	}
	if subs == nil {
		subs = []storage.Subscription{}
	}
	for i := range subs {
		subs[i] = normalizeSubscription(subs[i])
	}
	write(w, http.StatusOK, struct {
		Subscriptions []storage.Subscription `json:"subscriptions"`
	}{Subscriptions: subs})
	return http.StatusOK, nil
}

func (a *API) getSubscription(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireNoQuery(r.URL.RawQuery); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	sub, err := a.Store.GetSubscription(r.Context(), c.App, r.PathValue("sub_id"), c.Principal())
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, normalizeSubscription(sub))
	return http.StatusOK, nil
}

func (a *API) deleteSubscription(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.DeleteSubscription(r.Context(), c.App, r.PathValue("sub_id"), c.Principal()); err != nil {
		return 0, err
	}
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

type leaseRequest struct {
	Limit        *int `json:"limit,omitempty"`
	VisibilityMs *int `json:"visibility_ms,omitempty"`
}

func (a *API) leaseDeliveries(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req leaseRequest
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	opts := storage.LeaseOptions{}
	if req.Limit != nil {
		if *req.Limit < 1 || *req.Limit > 50 {
			return 0, storage.ErrInvalid
		}
		opts.MaxEvents = *req.Limit
	}
	if req.VisibilityMs != nil {
		if *req.VisibilityMs < 1000 || *req.VisibilityMs > 300000 {
			return 0, storage.ErrInvalid
		}
		opts.VisibilityMs = *req.VisibilityMs
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	result, err := a.Store.LeaseDeliveries(r.Context(), c.App, r.PathValue("sub_id"), c.Principal(), opts)
	if err != nil {
		if errors.Is(err, storage.ErrCursorExpired) {
			a.consumerCursorExpired.Add(1)
		}
		return 0, err
	}
	a.consumerLeases.Add(1)
	if result.ReclaimedRetry > 0 {
		a.consumerReclaimedRetry.Add(uint64(result.ReclaimedRetry))
	}
	if result.ReclaimedQuarantined > 0 {
		a.consumerReclaimedQuarantined.Add(uint64(result.ReclaimedQuarantined))
	}
	if result.RevokedCount > 0 {
		a.consumerRevoked.Add(uint64(result.RevokedCount))
	}
	if result.DeletedCount > 0 {
		a.consumerDeleted.Add(uint64(result.DeletedCount))
	}
	if result.Deliveries == nil {
		result.Deliveries = []storage.LeasedDelivery{}
	}
	write(w, http.StatusOK, result)
	return http.StatusOK, nil
}

type ackRequest struct {
	Items []storage.AckItem `json:"items"`
}

func (a *API) ackDeliveries(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req ackRequest
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if len(req.Items) < 1 || len(req.Items) > 100 {
		return 0, storage.ErrInvalid
	}
	seen := make(map[string]bool, len(req.Items))
	for _, item := range req.Items {
		if !uuid.MatchString(item.EventID) || !uuid.MatchString(item.LeaseToken) {
			return 0, storage.ErrInvalid
		}
		key := strings.ToLower(item.EventID)
		if seen[key] {
			return 0, storage.ErrInvalid
		}
		seen[key] = true
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	result, err := a.Store.AckDeliveries(r.Context(), c.App, r.PathValue("sub_id"), c.Principal(), req.Items)
	if err != nil {
		return 0, err
	}
	a.consumerAcks.Add(1)
	if result.Results == nil {
		result.Results = []storage.AckItemResult{}
	}
	write(w, http.StatusOK, result)
	return http.StatusOK, nil
}

type nackRequest struct {
	EventID      string  `json:"event_id"`
	LeaseToken   string  `json:"lease_token"`
	Action       *string `json:"action,omitempty"`
	RetryAfterMs *int    `json:"retry_after_ms,omitempty"`
	ErrorCode    string  `json:"error_code,omitempty"`
}

func (a *API) nackDelivery(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req nackRequest
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if !uuid.MatchString(req.EventID) || !uuid.MatchString(req.LeaseToken) {
		return 0, storage.ErrInvalid
	}
	action := "retry"
	if req.Action != nil {
		if *req.Action != "retry" && *req.Action != "quarantine" {
			return 0, storage.ErrInvalid
		}
		action = *req.Action
	}
	var retryAfter *int
	if req.RetryAfterMs != nil {
		if action != "retry" || *req.RetryAfterMs < 0 || *req.RetryAfterMs > 300000 {
			return 0, storage.ErrInvalid
		}
		v := *req.RetryAfterMs
		retryAfter = &v
	}
	if req.ErrorCode != "" && !consumerErrorCodeRegex.MatchString(req.ErrorCode) {
		return 0, storage.ErrInvalid
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	input := storage.NackInput{
		EventID:      req.EventID,
		LeaseToken:   req.LeaseToken,
		Action:       action,
		RetryAfterMs: retryAfter,
		ErrorCode:    req.ErrorCode,
	}
	result, err := a.Store.NackDelivery(r.Context(), c.App, r.PathValue("sub_id"), c.Principal(), input)
	if err != nil {
		return 0, err
	}
	a.consumerNacks.Add(1)
	write(w, http.StatusOK, result)
	return http.StatusOK, nil
}

type extendRequest struct {
	EventID      string `json:"event_id"`
	LeaseToken   string `json:"lease_token"`
	VisibilityMs *int   `json:"visibility_ms,omitempty"`
}

func (a *API) extendDelivery(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req extendRequest
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if !uuid.MatchString(req.EventID) || !uuid.MatchString(req.LeaseToken) {
		return 0, storage.ErrInvalid
	}
	if req.VisibilityMs != nil && (*req.VisibilityMs < 1000 || *req.VisibilityMs > 300000) {
		return 0, storage.ErrInvalid
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	visibilityMs := 0
	if req.VisibilityMs != nil {
		visibilityMs = *req.VisibilityMs
	} else {
		sub, err := a.Store.GetSubscription(r.Context(), c.App, r.PathValue("sub_id"), c.Principal())
		if err != nil {
			return 0, err
		}
		visibilityMs = sub.DefaultVisibilityMs
	}
	result, err := a.Store.ExtendDelivery(r.Context(), c.App, r.PathValue("sub_id"), c.Principal(), storage.ExtendInput{
		EventID:      req.EventID,
		LeaseToken:   req.LeaseToken,
		VisibilityMs: visibilityMs,
	})
	if err != nil {
		return 0, err
	}
	a.consumerExtends.Add(1)
	write(w, http.StatusOK, result)
	return http.StatusOK, nil
}

func (a *API) listQuarantine(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	q, err := parsePageQuery(r.URL.RawQuery, false, false)
	if err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	page, err := a.Store.ListQuarantine(r.Context(), c.App, r.PathValue("sub_id"), c.Principal(), q.cursor, q.limit)
	if err != nil {
		return 0, err
	}
	if page.Items == nil {
		page.Items = []storage.QuarantinedDelivery{}
	}
	write(w, http.StatusOK, page)
	return http.StatusOK, nil
}

func (a *API) requeueDelivery(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := requireEmptyBody(w, r); err != nil {
		return 0, err
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	if err := a.Store.RequeueDelivery(r.Context(), c.App, r.PathValue("sub_id"), r.PathValue("event_id"), c.Principal()); err != nil {
		return 0, err
	}
	a.consumerRequeued.Add(1)
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent, nil
}

type resetRequest struct {
	StartMode *string `json:"start_mode"`
}

func (a *API) resetSubscription(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req resetRequest
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	if req.StartMode == nil || (*req.StartMode != "head" && *req.StartMode != "join_floor") {
		return 0, storage.ErrInvalid
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	sub, err := a.Store.ResetSubscription(r.Context(), c.App, r.PathValue("sub_id"), c.Principal(), *req.StartMode)
	if err != nil {
		return 0, err
	}
	a.consumerResets.Add(1)
	write(w, http.StatusOK, normalizeSubscription(sub))
	return http.StatusOK, nil
}
