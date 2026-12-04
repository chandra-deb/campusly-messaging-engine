package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/storage"
	"github.com/lib/pq"
)

type Store interface {
	Create(ctx context.Context, app string, c storage.Conversation) (string, error)
	Join(ctx context.Context, app, id, who string) error
	Leave(ctx context.Context, app, id, who string) error
	RemoveMember(ctx context.Context, app, id string, target identity.Principal) error
	SetMemberRole(ctx context.Context, app, id string, target identity.Principal, role string) error
	Send(ctx context.Context, app, id, who string, input storage.Send) (storage.Message, error)
	History(ctx context.Context, app, id, who string, after int64, limit int) ([]storage.Message, error)
}

var _ Store = storage.Store{}

type API struct {
	Store        Store
	ReadyCheck   func(context.Context) error
	Auth         *identity.Verifier
	requests     atomic.Uint64
	failures     atomic.Uint64
	authFailures atomic.Uint64
	clientErrors atomic.Uint64
}

type operation func(http.ResponseWriter, *http.Request, *identity.Claims) (int, error)

var (
	uuid        = regexp.MustCompile("^[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}$")
	errStoreNil = errors.New("nil store")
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
				"# HELP messaging_client_errors_total Total client request errors returning 400, 404, 405, or 409.\n"+
				"# TYPE messaging_client_errors_total counter\n"+
				"messaging_client_errors_total %d\n",
			a.requests.Load(),
			a.failures.Load(),
			a.authFailures.Load(),
			a.clientErrors.Load(),
		)
	})
	mux.HandleFunc("POST /v1/conversations", a.authorize("provision", "provision", true, a.create))
	mux.HandleFunc("POST /v1/conversations/{id}/join", a.authorize("join", "join", false, a.join))
	mux.HandleFunc("POST /v1/conversations/{id}/leave", a.authorize("leave", "leave", false, a.leave))
	mux.HandleFunc("POST /v1/conversations/{id}/members/remove", a.authorize("remove_member", "members:write", true, a.removeMember))
	mux.HandleFunc("POST /v1/conversations/{id}/members/role", a.authorize("set_member_role", "members:write", true, a.setMemberRole))
	mux.HandleFunc("POST /v1/conversations/{id}/messages", a.authorize("send", "send", false, a.send))
	mux.HandleFunc("GET /v1/conversations/{id}/messages", a.authorize("history", "history", false, a.history))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	})
}

func (a *API) authorize(opName, scope string, serviceOnly bool, op operation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		a.requests.Add(1)
		w.Header().Set("Cache-Control", "no-store")

		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || raw == "" || a.Auth == nil {
			a.authFailures.Add(1)
			problem(w, http.StatusUnauthorized, "invalid_credential")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusUnauthorized,
				"outcome", "invalid_credential",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		c, err := a.Auth.Verify(raw)
		if err != nil {
			a.authFailures.Add(1)
			problem(w, http.StatusUnauthorized, "invalid_credential")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusUnauthorized,
				"outcome", "invalid_credential",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		if !c.Allows(scope) || (serviceOnly && c.Kind != "service") {
			a.authFailures.Add(1)
			problem(w, http.StatusForbidden, "scope_denied")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusForbidden,
				"outcome", "scope_denied",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		if id := r.PathValue("id"); id != "" && !uuid.MatchString(id) {
			a.clientErrors.Add(1)
			problem(w, http.StatusBadRequest, "invalid_request")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusBadRequest,
				"outcome", "invalid_request",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		status, err := op(w, r.WithContext(ctx), c)
		switch {
		case err == nil:
			slog.Info("request completed",
				"operation", opName,
				"status", status,
				"outcome", "ok",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrInvalid):
			a.clientErrors.Add(1)
			problem(w, http.StatusBadRequest, "invalid_request")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusBadRequest,
				"outcome", "invalid_request",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrConflict):
			a.clientErrors.Add(1)
			problem(w, http.StatusConflict, "key_conflict")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusConflict,
				"outcome", "key_conflict",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrLastManager):
			a.clientErrors.Add(1)
			problem(w, http.StatusConflict, "last_manager")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusConflict,
				"outcome", "last_manager",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrHidden):
			a.clientErrors.Add(1)
			problem(w, http.StatusNotFound, "unavailable")
			slog.Info("request completed",
				"operation", opName,
				"status", http.StatusNotFound,
				"outcome", "unavailable",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		default:
			a.failures.Add(1)
			cat := errorCategory(err)
			problem(w, http.StatusServiceUnavailable, "storage_unavailable")
			attrs := []any{
				"operation", opName,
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
	if ct := r.Header.Get("Content-Type"); ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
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
	if err := validateStrictValue(dec, target); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return storage.ErrInvalid
	}
	return nil
}

func validateStrictValue(dec *json.Decoder, t reflect.Type) error {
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
	default:
		return storage.ErrInvalid
	}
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
	id, err := a.Store.Create(r.Context(), c.App, req)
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

func (a *API) history(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return 0, storage.ErrInvalid
	}
	var after int64
	limit := 50
	for key, vals := range q {
		if len(vals) != 1 {
			return 0, storage.ErrInvalid
		}
		switch key {
		case "after":
			after, err = strconv.ParseInt(vals[0], 10, 64)
			if err != nil || after < 0 {
				return 0, storage.ErrInvalid
			}
		case "limit":
			limit, err = strconv.Atoi(vals[0])
			if err != nil || limit < 1 || limit > 100 {
				return 0, storage.ErrInvalid
			}
		default:
			return 0, storage.ErrInvalid
		}
	}
	if a.Store == nil {
		return 0, errStoreNil
	}
	msgs, err := a.Store.History(r.Context(), c.App, r.PathValue("id"), c.Principal().ID(), after, limit)
	if err != nil {
		return 0, err
	}
	if msgs == nil {
		msgs = []storage.Message{}
	}
	write(w, http.StatusOK, map[string]any{"messages": msgs})
	return http.StatusOK, nil
}
