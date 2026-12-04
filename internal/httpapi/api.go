package httpapi

import (
	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/storage"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type API struct {
	Store    storage.Store
	Auth     *identity.Verifier
	requests atomic.Uint64
	failures atomic.Uint64
}
type operation func(http.ResponseWriter, *http.Request, *identity.Claims) error

var uuid = regexp.MustCompile("^[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}$")

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { write(w, 200, map[string]string{"status": "alive"}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		var v int
		if err := a.Store.DB.QueryRowContext(ctx, "SELECT MAX(version) FROM schema_versions").Scan(&v); err != nil || v != 1 {
			problem(w, 503, "unready")
			return
		}
		write(w, 200, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "# TYPE messaging_requests_total counter\nmessaging_requests_total %d\n# TYPE messaging_storage_errors_total counter\nmessaging_storage_errors_total %d\n", a.requests.Load(), a.failures.Load())
	})
	mux.HandleFunc("POST /v1/conversations", a.authorize("provision", a.create))
	mux.HandleFunc("POST /v1/conversations/{id}/join", a.authorize("join", a.join))
	mux.HandleFunc("POST /v1/conversations/{id}/messages", a.authorize("send", a.send))
	mux.HandleFunc("GET /v1/conversations/{id}/messages", a.authorize("history", a.history))
	return mux
}
func (a *API) authorize(scope string, op operation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		a.requests.Add(1)
		w.Header().Set("Cache-Control", "no-store")
		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			problem(w, 401, "invalid_credential")
			return
		}
		c, err := a.Auth.Verify(raw)
		if err != nil {
			problem(w, 401, "invalid_credential")
			return
		}
		if !c.Allows(scope) || (scope == "provision" && c.Kind != "service") {
			problem(w, 403, "scope_denied")
			return
		}
		if id := r.PathValue("id"); id != "" && !uuid.MatchString(id) {
			problem(w, 400, "invalid_request")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		err = op(w, r.WithContext(ctx), c)
		switch {
		case err == nil:
		case errors.Is(err, storage.ErrInvalid):
			problem(w, 400, "invalid_request")
		case errors.Is(err, storage.ErrConflict):
			problem(w, 409, "key_conflict")
		case errors.Is(err, storage.ErrHidden):
			problem(w, 404, "unavailable")
		default:
			a.failures.Add(1)
			slog.Error("storage operation failed", "operation", scope)
			problem(w, 503, "storage_unavailable")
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
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(new(any)) != io.EOF {
		return storage.ErrInvalid
	}
	return nil
}
func (a *API) create(w http.ResponseWriter, r *http.Request, c *identity.Claims) error {
	var req storage.Conversation
	if err := read(w, r, &req); err != nil {
		return err
	}
	id, err := a.Store.Create(r.Context(), c.App, req)
	if err == nil {
		write(w, 200, map[string]string{"id": id})
	}
	return err
}
func (a *API) join(w http.ResponseWriter, r *http.Request, c *identity.Claims) error {
	err := a.Store.Join(r.Context(), c.App, r.PathValue("id"), c.Principal().ID())
	if err == nil {
		w.WriteHeader(204)
	}
	return err
}
func (a *API) send(w http.ResponseWriter, r *http.Request, c *identity.Claims) error {
	var req storage.Send
	if err := read(w, r, &req); err != nil {
		return err
	}
	m, err := a.Store.Send(r.Context(), c.App, r.PathValue("id"), c.Principal().ID(), req)
	if err == nil {
		write(w, 200, m)
	}
	return err
}
func (a *API) history(w http.ResponseWriter, r *http.Request, c *identity.Claims) error {
	q := r.URL.Query()
	var after int64
	limit := 50
	var err error
	if q.Has("after") {
		after, err = strconv.ParseInt(q.Get("after"), 10, 64)
		if err != nil || after < 0 {
			return storage.ErrInvalid
		}
	}
	if q.Has("limit") {
		limit, err = strconv.Atoi(q.Get("limit"))
		if err != nil || limit < 1 || limit > 100 {
			return storage.ErrInvalid
		}
	}
	msgs, err := a.Store.History(r.Context(), c.App, r.PathValue("id"), c.Principal().ID(), after, limit)
	if err == nil {
		write(w, 200, map[string]any{"messages": msgs})
	}
	return err
}
