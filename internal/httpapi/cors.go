package httpapi

import (
	"net/http"
	"strings"
	"time"

	"campusly.dev/messaging/internal/origin"
)

const (
	corsPreflightVary = "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
	corsAllowMethods  = "GET, POST"
	corsAllowHeaders  = "Authorization, Content-Type, Accept"
	corsMaxAge        = "600"
)

func isOpsPath(path string) bool {
	switch path {
	case "/healthz", "/readyz", "/metrics":
		return true
	default:
		return false
	}
}

func validPreflight(r *http.Request) bool {
	if r.RequestURI == "*" {
		return false
	}
	methods := r.Header.Values("Access-Control-Request-Method")
	if len(methods) != 1 {
		return false
	}
	switch strings.TrimSpace(methods[0]) {
	case http.MethodGet, http.MethodPost:
	default:
		return false
	}
	headers := r.Header.Values("Access-Control-Request-Headers")
	for _, value := range headers {
		for token := range strings.SplitSeq(value, ",") {
			switch strings.ToLower(strings.TrimSpace(token)) {
			case "authorization", "content-type", "accept":
			default:
				return false
			}
		}
	}
	return true
}

func (a *API) wrapCORS(next http.Handler) http.Handler {
	allowed := origin.NewAllowlist(a.AllowedOrigins)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if isOpsPath(r.URL.Path) {
			if len(r.Header.Values("Origin")) == 0 {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Add("Vary", "Origin")
			problem(w, http.StatusForbidden, "forbidden")
			return
		}

		start := time.Now()
		w.Header().Add("Vary", "Origin")
		values := r.Header.Values("Origin")
		if len(values) == 0 {
			next.ServeHTTP(w, r)
			return
		}
		matched, _, ok := origin.MatchExact(values, allowed)
		if !ok {
			a.requests.Add(1)
			a.authFailures.Add(1)
			problem(w, http.StatusForbidden, "forbidden")
			a.recordOperation(opCORSRejected, http.StatusForbidden, start)
			return
		}

		if r.Method == http.MethodOptions && len(r.Header.Values("Access-Control-Request-Method")) > 0 {
			w.Header().Set("Vary", corsPreflightVary)
			if !validPreflight(r) {
				problem(w, http.StatusForbidden, "forbidden")
				a.requests.Add(1)
				a.authFailures.Add(1)
				a.recordOperation(opCORSRejected, http.StatusForbidden, start)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", matched)
			w.Header().Set("Access-Control-Allow-Methods", corsAllowMethods)
			w.Header().Set("Access-Control-Allow-Headers", corsAllowHeaders)
			w.Header().Set("Access-Control-Max-Age", corsMaxAge)
			w.WriteHeader(http.StatusNoContent)
			a.requests.Add(1)
			a.recordOperation(opCORSPreflight, http.StatusNoContent, start)
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", matched)
		next.ServeHTTP(w, r)
	})
}
