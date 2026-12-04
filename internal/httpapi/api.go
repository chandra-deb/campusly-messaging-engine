package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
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

var uuid = regexp.MustCompile("^[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}$")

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
	mux.HandleFunc("POST /v1/conversations", a.authorize("provision", a.create))
	mux.HandleFunc("POST /v1/conversations/{id}/join", a.authorize("join", a.join))
	mux.HandleFunc("POST /v1/conversations/{id}/messages", a.authorize("send", a.send))
	mux.HandleFunc("GET /v1/conversations/{id}/messages", a.authorize("history", a.history))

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

func (a *API) authorize(scope string, op operation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		a.requests.Add(1)
		w.Header().Set("Cache-Control", "no-store")

		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || raw == "" || a.Auth == nil {
			a.authFailures.Add(1)
			problem(w, http.StatusUnauthorized, "invalid_credential")
			slog.Info("request completed",
				"operation", scope,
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
				"operation", scope,
				"status", http.StatusUnauthorized,
				"outcome", "invalid_credential",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		if !c.Allows(scope) || (scope == "provision" && c.Kind != "service") {
			a.authFailures.Add(1)
			problem(w, http.StatusForbidden, "scope_denied")
			slog.Info("request completed",
				"operation", scope,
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
				"operation", scope,
				"status", http.StatusBadRequest,
				"outcome", "invalid_request",
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return
		}
		if a.Store == nil {
			a.failures.Add(1)
			problem(w, http.StatusServiceUnavailable, "storage_unavailable")
			slog.Error("storage operation failed",
				"operation", scope,
				"status", http.StatusServiceUnavailable,
				"outcome", "storage_unavailable",
				"duration_ms", time.Since(start).Milliseconds(),
				"category", "storage_error",
			)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		status, err := op(w, r.WithContext(ctx), c)
		switch {
		case err == nil:
			slog.Info("request completed",
				"operation", scope,
				"status", status,
				"outcome", "ok",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrInvalid):
			a.clientErrors.Add(1)
			problem(w, http.StatusBadRequest, "invalid_request")
			slog.Info("request completed",
				"operation", scope,
				"status", http.StatusBadRequest,
				"outcome", "invalid_request",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrConflict):
			a.clientErrors.Add(1)
			problem(w, http.StatusConflict, "key_conflict")
			slog.Info("request completed",
				"operation", scope,
				"status", http.StatusConflict,
				"outcome", "key_conflict",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		case errors.Is(err, storage.ErrHidden):
			a.clientErrors.Add(1)
			problem(w, http.StatusNotFound, "unavailable")
			slog.Info("request completed",
				"operation", scope,
				"status", http.StatusNotFound,
				"outcome", "unavailable",
				"duration_ms", time.Since(start).Milliseconds(),
			)
		default:
			a.failures.Add(1)
			cat := errorCategory(err)
			problem(w, http.StatusServiceUnavailable, "storage_unavailable")
			attrs := []any{
				"operation", scope,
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
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(new(any)) != io.EOF {
		return storage.ErrInvalid
	}
	return nil
}

func (a *API) create(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	var req storage.Conversation
	if err := read(w, r, &req); err != nil {
		return 0, err
	}
	id, err := a.Store.Create(r.Context(), c.App, req)
	if err != nil {
		return 0, err
	}
	write(w, http.StatusOK, map[string]string{"id": id})
	return http.StatusOK, nil
}

func (a *API) join(w http.ResponseWriter, r *http.Request, c *identity.Claims) (int, error) {
	if err := a.Store.Join(r.Context(), c.App, r.PathValue("id"), c.Principal().ID()); err != nil {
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
