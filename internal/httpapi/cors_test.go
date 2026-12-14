package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"campusly.dev/messaging/internal/storage"
)

const (
	testAllowedOrigin   = "https://app.example.com"
	testSecondOrigin    = "http://localhost:3000"
	testForbiddenOrigin = "https://evil.example.com"
)

func corsVaryContains(rec *httptest.ResponseRecorder, token string) bool {
	for _, value := range rec.Header().Values("Vary") {
		for part := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func corsMetrics(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func corsAssertRejection(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := decodeError(t, rec); got != "forbidden" {
		t.Fatalf("error = %q, want forbidden", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if !corsVaryContains(rec, "Origin") {
		t.Fatalf("Vary = %q, want Origin", rec.Header().Values("Vary"))
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want empty", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
		t.Fatalf("Access-Control-Allow-Credentials = %q, want empty", got)
	}
}

func TestCORSOpsPathsRejectAnyOriginWithoutV1Metrics(t *testing.T) {
	api := &API{
		Store:          &fakeStore{},
		ReadyCheck:     func(context.Context) error { return nil },
		AllowedOrigins: []string{testAllowedOrigin},
	}
	h := api.Handler()

	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		for _, tc := range []struct {
			name   string
			values []string
		}{
			{"allowed_origin", []string{testAllowedOrigin}},
			{"disallowed_origin", []string{testForbiddenOrigin}},
			{"empty_origin", []string{""}},
			{"multiple_origins", []string{testAllowedOrigin, testAllowedOrigin}},
		} {
			t.Run(path+"_"+tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, path, nil)
				for _, value := range tc.values {
					req.Header.Add("Origin", value)
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				corsAssertRejection(t, rec)
				if rec.Header().Get("Access-Control-Allow-Methods") != "" ||
					rec.Header().Get("Access-Control-Allow-Headers") != "" ||
					rec.Header().Get("Access-Control-Max-Age") != "" {
					t.Fatalf("ops rejection emitted allow headers: %v", rec.Header())
				}
			})
		}
	}

	// Operational probes without Origin still work and carry no CORS headers.
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s without Origin status = %d, want 200", path, rec.Code)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("GET %s Cache-Control = %q, want no-store", path, got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("GET %s Access-Control-Allow-Origin = %q, want empty", path, got)
		}
	}

	body := corsMetrics(t, h)
	for _, want := range []string{
		"messaging_requests_total 0\n",
		"messaging_auth_failures_total 0\n",
		`messaging_api_requests_total{route="cors_rejected",status="4xx"} 0`,
		`messaging_api_requests_total{route="cors_preflight",status="2xx"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "messaging_api_requests_total{") && !strings.HasSuffix(line, " 0") {
			t.Fatalf("ops rejection incremented route metric: %s", line)
		}
	}
}

func TestCORSOriginExactMatchingFailsClosed(t *testing.T) {
	auth := newTestAuth(t)
	storeCalled := false
	api := &API{
		Store: &fakeStore{
			historyPageFn: func(context.Context, string, string, string, storage.HistoryOptions) (storage.HistoryResult, error) {
				storeCalled = true
				return storage.HistoryResult{}, nil
			},
		},
		Auth:           auth.verifier,
		AllowedOrigins: []string{testAllowedOrigin, testSecondOrigin},
	}
	h := api.Handler()
	tok := auth.token(t, "human", "alice", "history")

	cases := []struct {
		name   string
		values []string
	}{
		{"disallowed_origin", []string{testForbiddenOrigin}},
		{"uppercase_scheme_mismatch", []string{"HTTPS://app.example.com"}},
		{"uppercase_host_mismatch", []string{"https://App.example.com"}},
		{"trailing_slash", []string{testAllowedOrigin + "/"}},
		{"null_origin", []string{"null"}},
		{"whitespace_padded", []string{" " + testAllowedOrigin}},
		{"port_mismatch", []string{"https://app.example.com:443"}},
		{"prefix_mismatch", []string{"https://app.example.com.evil.test"}},
		{"duplicate_allowed_headers", []string{testAllowedOrigin, testAllowedOrigin}},
		{"duplicate_mixed_headers", []string{testAllowedOrigin, testForbiddenOrigin}},
		{"empty_origin_header", []string{""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/conversations/"+testRoomID+"/messages", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			for _, value := range tc.values {
				req.Header.Add("Origin", value)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			corsAssertRejection(t, rec)
		})
	}
	if storeCalled {
		t.Fatal("store invoked for rejected CORS request")
	}

	body := corsMetrics(t, h)
	wantCount := len(cases)
	for _, want := range []string{
		"messaging_requests_total " + itoa(wantCount) + "\n",
		"messaging_auth_failures_total " + itoa(wantCount) + "\n",
		`messaging_api_requests_total{route="cors_rejected",status="4xx"} ` + itoa(wantCount),
		`messaging_api_request_duration_seconds_count{route="other"} ` + itoa(wantCount),
		`messaging_api_requests_total{route="history",status="2xx"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	digits := make([]byte, 0, 8)
	for n > 0 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
		n /= 10
	}
	return string(digits)
}

func TestCORSUnsetAllowlistRejectsAnyPresentOrigin(t *testing.T) {
	api := &API{Store: &fakeStore{}, Auth: newTestAuth(t).verifier}
	h := api.Handler()

	req := httptest.NewRequest(http.MethodGet, "/v1/discover/conversations", nil)
	req.Header.Set("Origin", testAllowedOrigin)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	corsAssertRejection(t, rec)

	body := corsMetrics(t, h)
	for _, want := range []string{
		"messaging_requests_total 1\n",
		"messaging_auth_failures_total 1\n",
		`messaging_api_requests_total{route="cors_rejected",status="4xx"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

func TestCORSAllowedOriginOnActualResponses(t *testing.T) {
	auth := newTestAuth(t)
	humanSend := auth.token(t, "human", "alice", "send")
	humanJoin := auth.token(t, "human", "alice", "join")

	cases := []struct {
		name       string
		method     string
		path       string
		token      string
		body       string
		store      *fakeStore
		wantStatus int
		wantErr    string
	}{
		{
			name:       "send_200",
			method:     http.MethodPost,
			path:       "/v1/conversations/" + testRoomID + "/messages",
			token:      humanSend,
			body:       `{"client_key":"k1","text":"hello"}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "join_204",
			method:     http.MethodPost,
			path:       "/v1/conversations/" + testRoomID + "/join",
			token:      humanJoin,
			wantStatus: http.StatusNoContent,
		},
		{
			name:       "invalid_request_400",
			method:     http.MethodPost,
			path:       "/v1/conversations/" + testRoomID + "/messages",
			token:      humanSend,
			body:       `{"client_key":"k1","text":"hello"} trailing`,
			wantStatus: http.StatusBadRequest,
			wantErr:    "invalid_request",
		},
		{
			name:       "invalid_credential_401",
			method:     http.MethodGet,
			path:       "/v1/conversations/" + testRoomID + "/messages",
			wantStatus: http.StatusUnauthorized,
			wantErr:    "invalid_credential",
		},
		{
			name:       "scope_denied_403",
			method:     http.MethodGet,
			path:       "/v1/conversations/" + testRoomID + "/messages",
			token:      humanSend,
			wantStatus: http.StatusForbidden,
			wantErr:    "scope_denied",
		},
		{
			name:       "not_found_404",
			method:     http.MethodGet,
			path:       "/v1/unknown",
			token:      humanSend,
			wantStatus: http.StatusNotFound,
			wantErr:    "unavailable",
		},
		{
			name:       "method_not_allowed_405",
			method:     http.MethodDelete,
			path:       "/v1/conversations",
			token:      humanSend,
			wantStatus: http.StatusMethodNotAllowed,
			wantErr:    "method_not_allowed",
		},
		{
			name:   "key_conflict_409",
			method: http.MethodPost,
			path:   "/v1/conversations/" + testRoomID + "/messages",
			token:  humanSend,
			body:   `{"client_key":"k1","text":"hello"}`,
			store: &fakeStore{
				sendFn: func(context.Context, string, string, string, storage.Send) (storage.Message, error) {
					return storage.Message{}, storage.ErrConflict
				},
			},
			wantStatus: http.StatusConflict,
			wantErr:    "key_conflict",
		},
		{
			name:   "storage_unavailable_503",
			method: http.MethodPost,
			path:   "/v1/conversations/" + testRoomID + "/messages",
			token:  humanSend,
			body:   `{"client_key":"k1","text":"hello"}`,
			store: &fakeStore{
				sendFn: func(context.Context, string, string, string, storage.Send) (storage.Message, error) {
					return storage.Message{}, errors.New("storage down")
				},
			},
			wantStatus: http.StatusServiceUnavailable,
			wantErr:    "storage_unavailable",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.store
			if store == nil {
				store = &fakeStore{}
			}
			api := &API{
				Store:          store,
				Auth:           auth.verifier,
				AllowedOrigins: []string{testAllowedOrigin},
			}
			h := api.Handler()

			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Origin", testAllowedOrigin)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != testAllowedOrigin {
				t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, testAllowedOrigin)
			}
			if !corsVaryContains(rec, "Origin") {
				t.Fatalf("Vary = %q, want Origin", rec.Header().Values("Vary"))
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
			if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
				t.Fatalf("Access-Control-Allow-Credentials = %q, want empty", got)
			}
			if tc.wantErr != "" {
				if got := decodeError(t, rec); got != tc.wantErr {
					t.Fatalf("error = %q, want %q", got, tc.wantErr)
				}
			}
			if tc.wantStatus == http.StatusMethodNotAllowed {
				if allow := rec.Header().Get("Allow"); !strings.Contains(allow, http.MethodPost) {
					t.Fatalf("Allow = %q, want POST", allow)
				}
			}
		})
	}
}

func TestCORSNonPreflightOptionsFallsThrough(t *testing.T) {
	api := &API{
		Store:          &fakeStore{},
		Auth:           newTestAuth(t).verifier,
		AllowedOrigins: []string{testAllowedOrigin},
	}
	h := api.Handler()

	t.Run("allowed_origin_without_acrm_405", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "/v1/conversations", nil)
		req.Header.Set("Origin", testAllowedOrigin)
		req.Header.Set("Access-Control-Request-Headers", "authorization")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405 (body=%s)", rec.Code, rec.Body.String())
		}
		if got := decodeError(t, rec); got != "method_not_allowed" {
			t.Fatalf("error = %q, want method_not_allowed", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != testAllowedOrigin {
			t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, testAllowedOrigin)
		}
		if !corsVaryContains(rec, "Origin") {
			t.Fatalf("Vary = %q, want Origin", rec.Header().Values("Vary"))
		}
		if allow := rec.Header().Get("Allow"); !strings.Contains(allow, http.MethodPost) {
			t.Fatalf("Allow = %q, want POST", allow)
		}
		if rec.Header().Get("Access-Control-Allow-Methods") != "" || rec.Header().Get("Access-Control-Allow-Headers") != "" {
			t.Fatalf("non-preflight OPTIONS emitted preflight headers: %v", rec.Header())
		}
	})

	t.Run("absent_origin_options_405", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodOptions, "/v1/conversations", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405 (body=%s)", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want empty", got)
		}
		if !corsVaryContains(rec, "Origin") {
			t.Fatalf("Vary = %q, want Origin", rec.Header().Values("Vary"))
		}
	})
}

func TestCORSPreflightSuccess(t *testing.T) {
	// Nil Auth/Store proves preflight succeeds before authentication and storage.
	api := &API{AllowedOrigins: []string{testAllowedOrigin, testSecondOrigin}}
	h := api.Handler()

	cases := []struct {
		name    string
		path    string
		origin  string
		method  string
		headers []string
	}{
		{"get_without_headers", "/v1/conversations/" + testRoomID + "/messages", testAllowedOrigin, "GET", nil},
		{"post_with_trimmed_method", "/v1/conversations", testSecondOrigin, " POST ", nil},
		{"post_with_single_header", "/v1/conversations", testAllowedOrigin, "POST", []string{"Authorization"}},
		{"post_with_comma_headers", "/v1/conversations", testAllowedOrigin, "POST", []string{"authorization, content-type, accept"}},
		{"post_with_uppercase_headers", "/v1/conversations", testAllowedOrigin, "POST", []string{"ACCEPT, CONTENT-TYPE"}},
		{"post_with_multiple_header_lines", "/v1/conversations", testAllowedOrigin, "POST", []string{"Authorization, Content-Type", "Accept"}},
		{"unknown_route_preflight", "/v1/unknown", testAllowedOrigin, "GET", []string{"accept"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, tc.path, nil)
			req.Header.Set("Origin", tc.origin)
			req.Header.Set("Access-Control-Request-Method", tc.method)
			for _, value := range tc.headers {
				req.Header.Add("Access-Control-Request-Headers", value)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want 204 (body=%s)", rec.Code, rec.Body.String())
			}
			if rec.Body.Len() != 0 {
				t.Fatalf("preflight body = %q, want empty", rec.Body.String())
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != tc.origin {
				t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, tc.origin)
			}
			if got := rec.Header().Get("Access-Control-Allow-Methods"); got != "GET, POST" {
				t.Fatalf("Access-Control-Allow-Methods = %q, want %q", got, "GET, POST")
			}
			if got := rec.Header().Get("Access-Control-Allow-Headers"); got != "Authorization, Content-Type, Accept" {
				t.Fatalf("Access-Control-Allow-Headers = %q", got)
			}
			if got := rec.Header().Get("Access-Control-Max-Age"); got != "600" {
				t.Fatalf("Access-Control-Max-Age = %q, want 600", got)
			}
			if got := rec.Header().Get("Vary"); got != corsPreflightVary {
				t.Fatalf("Vary = %q, want %q", got, corsPreflightVary)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
			if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
				t.Fatalf("Access-Control-Allow-Credentials = %q, want empty", got)
			}
		})
	}

	body := corsMetrics(t, h)
	wantCount := itoa(len(cases))
	for _, want := range []string{
		"messaging_requests_total " + wantCount + "\n",
		"messaging_auth_failures_total 0\n",
		`messaging_api_requests_total{route="cors_preflight",status="2xx"} ` + wantCount,
		`messaging_api_requests_total{route="cors_rejected",status="4xx"} 0`,
		`messaging_api_request_duration_seconds_count{route="other"} ` + wantCount,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

func TestCORSPreflightValidationRejections(t *testing.T) {
	cases := []struct {
		name       string
		origin     string
		method     string
		methods    []string
		headers    []string
		requestURI string
		wantVary   string
	}{
		{"disallowed_origin", testForbiddenOrigin, "POST", []string{"POST"}, nil, "", "Origin"},
		{"request_uri_star", testAllowedOrigin, "POST", []string{"POST"}, nil, "*", corsPreflightVary},
		{"delete_method", testAllowedOrigin, "", []string{"DELETE"}, nil, "", corsPreflightVary},
		{"put_method", testAllowedOrigin, "", []string{"PUT"}, nil, "", corsPreflightVary},
		{"lowercase_get_method", testAllowedOrigin, "", []string{"get"}, nil, "", corsPreflightVary},
		{"lowercase_post_method", testAllowedOrigin, "", []string{"post"}, nil, "", corsPreflightVary},
		{"combined_method_list", testAllowedOrigin, "", []string{"GET, POST"}, nil, "", corsPreflightVary},
		{"empty_method_header", testAllowedOrigin, "", []string{""}, nil, "", corsPreflightVary},
		{"whitespace_method_header", testAllowedOrigin, "", []string{" "}, nil, "", corsPreflightVary},
		{"multiple_method_headers", testAllowedOrigin, "", []string{"GET", "POST"}, nil, "", corsPreflightVary},
		{"disallowed_header_x_custom", testAllowedOrigin, "POST", []string{"POST"}, []string{"X-Custom"}, "", corsPreflightVary},
		{"disallowed_header_cookie", testAllowedOrigin, "POST", []string{"POST"}, []string{"cookie"}, "", corsPreflightVary},
		{"disallowed_header_accept_encoding", testAllowedOrigin, "POST", []string{"POST"}, []string{"accept-encoding"}, "", corsPreflightVary},
		{"mixed_allowed_and_disallowed_headers", testAllowedOrigin, "POST", []string{"POST"}, []string{"authorization, x-custom"}, "", corsPreflightVary},
		{"empty_headers_value", testAllowedOrigin, "POST", []string{"POST"}, []string{""}, "", corsPreflightVary},
		{"whitespace_headers_value", testAllowedOrigin, "POST", []string{"POST"}, []string{" "}, "", corsPreflightVary},
		{"comma_only_headers_value", testAllowedOrigin, "POST", []string{"POST"}, []string{", "}, "", corsPreflightVary},
		{"trailing_comma_headers_value", testAllowedOrigin, "POST", []string{"POST"}, []string{"authorization,"}, "", corsPreflightVary},
		{"leading_comma_headers_value", testAllowedOrigin, "POST", []string{"POST"}, []string{",authorization"}, "", corsPreflightVary},
		{"empty_token_between_headers", testAllowedOrigin, "POST", []string{"POST"}, []string{"authorization,,content-type"}, "", corsPreflightVary},
		{"one_header_line_empty_among_valid", testAllowedOrigin, "POST", []string{"POST"}, []string{"authorization", ""}, "", corsPreflightVary},
	}

	api := &API{AllowedOrigins: []string{testAllowedOrigin}}
	h := api.Handler()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/v1/conversations", nil)
			req.Header.Set("Origin", tc.origin)
			if tc.methods != nil {
				for _, value := range tc.methods {
					req.Header.Add("Access-Control-Request-Method", value)
				}
			} else {
				req.Header.Set("Access-Control-Request-Method", tc.method)
			}
			for _, value := range tc.headers {
				req.Header.Add("Access-Control-Request-Headers", value)
			}
			if tc.requestURI != "" {
				req.RequestURI = tc.requestURI
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			corsAssertRejection(t, rec)
			if got := rec.Header().Get("Vary"); got != tc.wantVary {
				t.Fatalf("Vary = %q, want %q", got, tc.wantVary)
			}
			for _, header := range []string{
				"Access-Control-Allow-Methods",
				"Access-Control-Allow-Headers",
				"Access-Control-Max-Age",
			} {
				if got := rec.Header().Get(header); got != "" {
					t.Fatalf("%s = %q, want empty on rejected preflight", header, got)
				}
			}
		})
	}

	body := corsMetrics(t, h)
	wantCount := itoa(len(cases))
	for _, want := range []string{
		"messaging_requests_total " + wantCount + "\n",
		"messaging_auth_failures_total " + wantCount + "\n",
		`messaging_api_requests_total{route="cors_rejected",status="4xx"} ` + wantCount,
		`messaging_api_requests_total{route="cors_preflight",status="2xx"} 0`,
		`messaging_api_request_duration_seconds_count{route="other"} ` + wantCount,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

func corsGetWithOrigins(h http.Handler, path string, origins ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	for _, origin := range origins {
		req.Header.Add("Origin", origin)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestCORSOpsPathEdgeCases(t *testing.T) {
	t.Run("query_string_preserves_ops_rejection", func(t *testing.T) {
		api := &API{
			Store:          &fakeStore{},
			AllowedOrigins: []string{testAllowedOrigin},
		}
		h := api.Handler()

		for _, path := range []string{"/healthz?x=1", "/readyz?x=1", "/metrics?x=1"} {
			for _, tc := range []struct {
				name    string
				origins []string
			}{
				{"allowed_origin", []string{testAllowedOrigin}},
				{"disallowed_origin", []string{testForbiddenOrigin}},
				{"duplicate_origins", []string{testAllowedOrigin, testForbiddenOrigin}},
			} {
				t.Run(path+"_"+tc.name, func(t *testing.T) {
					rec := corsGetWithOrigins(h, path, tc.origins...)
					corsAssertRejection(t, rec)
					for _, header := range []string{
						"Access-Control-Allow-Methods",
						"Access-Control-Allow-Headers",
						"Access-Control-Max-Age",
					} {
						if got := rec.Header().Get(header); got != "" {
							t.Fatalf("%s = %q, want empty on ops rejection", header, got)
						}
					}
				})
			}
		}

		// Query strings do not prevent the ops handlers from serving when Origin is absent.
		if rec := corsGetWithOrigins(h, "/healthz?x=1"); rec.Code != http.StatusOK {
			t.Fatalf("/healthz?x=1 without Origin status = %d, want 200", rec.Code)
		}
		if rec := corsGetWithOrigins(h, "/readyz?x=1"); rec.Code != http.StatusServiceUnavailable || decodeError(t, rec) != "unready" {
			t.Fatalf("/readyz?x=1 without Origin -> status=%d body=%s", rec.Code, rec.Body.String())
		}
		metricsRec := corsGetWithOrigins(h, "/metrics?x=1")
		if metricsRec.Code != http.StatusOK {
			t.Fatalf("/metrics?x=1 without Origin status = %d, want 200", metricsRec.Code)
		}
		body := metricsRec.Body.String()
		if !strings.Contains(body, "messaging_requests_total 0\n") ||
			!strings.Contains(body, `messaging_api_requests_total{route="cors_rejected",status="4xx"} 0`) {
			t.Fatalf("/metrics missing zero counters after ops rejections:\n%s", body)
		}
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "messaging_api_requests_total{") && !strings.HasSuffix(line, " 0") {
				t.Fatalf("query-string ops rejection incremented route metric: %s", line)
			}
		}
	})

	t.Run("duplicate_origin_on_healthz", func(t *testing.T) {
		api := &API{
			Store:          &fakeStore{},
			AllowedOrigins: []string{testAllowedOrigin},
		}
		h := api.Handler()
		for _, origins := range [][]string{
			{testAllowedOrigin, testAllowedOrigin},
			{testAllowedOrigin, testForbiddenOrigin},
			{testForbiddenOrigin, testForbiddenOrigin},
		} {
			t.Run(strings.Join(origins, ","), func(t *testing.T) {
				rec := corsGetWithOrigins(h, "/healthz", origins...)
				corsAssertRejection(t, rec)
				if values := rec.Header().Values("Vary"); len(values) != 1 || values[0] != "Origin" {
					t.Fatalf("Vary = %v, want [Origin]", values)
				}
				for _, header := range []string{
					"Access-Control-Allow-Methods",
					"Access-Control-Allow-Headers",
					"Access-Control-Max-Age",
				} {
					if got := rec.Header().Get(header); got != "" {
						t.Fatalf("%s = %q, want empty on ops rejection", header, got)
					}
				}
			})
		}
		body := corsMetrics(t, h)
		if !strings.Contains(body, "messaging_requests_total 0\n") ||
			!strings.Contains(body, `messaging_api_requests_total{route="cors_rejected",status="4xx"} 0`) {
			t.Fatalf("duplicate Origin ops rejection was counted:\n%s", body)
		}
	})

	t.Run("double_slash_and_trailing_slash_paths", func(t *testing.T) {
		api := &API{
			Store:          &fakeStore{},
			AllowedOrigins: []string{testAllowedOrigin},
		}
		h := api.Handler()

		// //healthz is canonicalized by ServeMux with a redirect and never serves the alive body.
		rec := corsGetWithOrigins(h, "//healthz")
		if rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "/healthz" {
			t.Fatalf("//healthz without Origin -> status=%d location=%q, want 301 /healthz", rec.Code, rec.Header().Get("Location"))
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("//healthz Cache-Control = %q, want no-store", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("//healthz without Origin Access-Control-Allow-Origin = %q, want empty", got)
		}
		if strings.Contains(rec.Body.String(), `"status"`) {
			t.Fatalf("//healthz served alive body: %s", rec.Body.String())
		}

		rec = corsGetWithOrigins(h, "//healthz", testForbiddenOrigin)
		corsAssertRejection(t, rec)

		rec = corsGetWithOrigins(h, "//healthz", testAllowedOrigin)
		if rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "/healthz" {
			t.Fatalf("//healthz allowed Origin -> status=%d location=%q, want 301 /healthz", rec.Code, rec.Header().Get("Location"))
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != testAllowedOrigin {
			t.Fatalf("//healthz allowed Origin Access-Control-Allow-Origin = %q, want %q", got, testAllowedOrigin)
		}
		if strings.Contains(rec.Body.String(), `"status"`) {
			t.Fatalf("//healthz allowed Origin served alive body: %s", rec.Body.String())
		}

		// /healthz/ is not an ops endpoint; it is an unknown path with normal CORS rules.
		rec = corsGetWithOrigins(h, "/healthz/")
		if rec.Code != http.StatusNotFound || decodeError(t, rec) != "unavailable" {
			t.Fatalf("/healthz/ without Origin -> status=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("/healthz/ without Origin Access-Control-Allow-Origin = %q, want empty", got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("/healthz/ Cache-Control = %q, want no-store", got)
		}

		rec = corsGetWithOrigins(h, "/healthz/", testForbiddenOrigin)
		corsAssertRejection(t, rec)

		rec = corsGetWithOrigins(h, "/healthz/", testAllowedOrigin)
		if rec.Code != http.StatusNotFound || decodeError(t, rec) != "unavailable" {
			t.Fatalf("/healthz/ allowed Origin -> status=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != testAllowedOrigin {
			t.Fatalf("/healthz/ allowed Origin Access-Control-Allow-Origin = %q, want %q", got, testAllowedOrigin)
		}

		// The canonical ops route still rejects that same allowed Origin.
		rec = corsGetWithOrigins(h, "/healthz", testAllowedOrigin)
		corsAssertRejection(t, rec)
	})
}
