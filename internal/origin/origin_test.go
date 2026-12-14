package origin

import (
	"fmt"
	"reflect"
	"testing"
)

func TestCanonicalOrigin(t *testing.T) {
	valid := []struct {
		raw  string
		want string
	}{
		{"http://example.com", "http://example.com"},
		{"HTTPS://EXAMPLE.COM", "https://example.com"},
		{"http://localhost:3000", "http://localhost:3000"},
		{"http://example.com:1", "http://example.com:1"},
		{"http://example.com:65535", "http://example.com:65535"},
		{"https://[2001:DB8::1]", "https://[2001:db8::1]"},
		{"HTTPS://[2001:DB8::1]:8443", "https://[2001:db8::1]:8443"},
		{"http://x", "http://x"},
		{"http://x.", "http://x."},
		{"http://a_b.example.com", "http://a_b.example.com"},
		{"https://[::ffff:192.0.2.1]", "https://[::ffff:192.0.2.1]"},
	}
	for i, tc := range valid {
		t.Run(fmt.Sprintf("valid_%d", i), func(t *testing.T) {
			got, err := CanonicalOrigin(tc.raw)
			if err != nil || got != tc.want {
				t.Fatalf("CanonicalOrigin(%q) = %q, %v; want %q, nil", tc.raw, got, err, tc.want)
			}
		})
	}

	invalid := []string{
		"", " ", "null", "http://", "http://x/", "http://x?", "http://x#", "http://x/a",
		"http://x:65536", "http://x:", "http://x:+80", "http://x:abc", "ftp://x",
		"http://*.example.com", "http://user@x", "http://x%2e", "http://é.com",
		"http://[::1%25eth0]", "http://[::1]x", "http://::1", "http://x:0",
		"http://x:00", "http://x:01", "http://x:080", "http://[::1]:",
		"http://[::1]:0", "http://[::1]:65536", "http://x:80:90",
		" http://x", "http://x ", "\thttp://x", "http://x\n", "http://x:80 ",
		"//x", "http:/x", "http://[2001:db8::1]:65536",
	}
	for i, raw := range invalid {
		t.Run(fmt.Sprintf("invalid_%d", i), func(t *testing.T) {
			if got, err := CanonicalOrigin(raw); err == nil {
				t.Fatalf("CanonicalOrigin(%q) = %q, nil; want error", raw, got)
			}
		})
	}
}

func TestParseAllowedOrigins(t *testing.T) {
	if origins, err := ParseAllowedOrigins(""); err != nil || origins != nil {
		t.Fatalf("ParseAllowedOrigins(\"\") = %v, %v; want nil, nil", origins, err)
	}

	got, err := ParseAllowedOrigins(" HTTP://EXAMPLE.COM:8080, http://example.com:8080, https://[2001:DB8::1], https://localhost ")
	want := []string{"http://example.com:8080", "https://[2001:db8::1]", "https://localhost"}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ParseAllowedOrigins = %v, %v; want %v, nil", got, err, want)
	}

	invalid := []string{
		" ", "null", "http://", "http://x/", "http://x?", "http://x#", "http://x/a",
		"http://x:65536", "http://x:", "http://x:+80", "http://x:abc", "ftp://x",
		"http://*.example.com", "http://user@x", "http://x%2e", "http://é.com",
		"http://[::1%25eth0]", "http://[::1]x", "http://::1", "https://x,,https://y", "https://x,",
		",https://x", "https://x, https://y,",
	}
	for i, raw := range invalid {
		t.Run(fmt.Sprintf("invalid_%d", i), func(t *testing.T) {
			if origins, err := ParseAllowedOrigins(raw); err == nil {
				t.Fatalf("ParseAllowedOrigins(%q) = %v, nil; want error", raw, origins)
			}
		})
	}
}

func TestNewAllowlistAndMatchExact(t *testing.T) {
	allowed := NewAllowlist([]string{
		"HTTPS://APP.EXAMPLE.COM",
		"https://app.example.com",
		"http://localhost:3000",
		"https://bad.example.com/",
		"null",
	})
	wantAllowed := map[string]struct{}{
		"https://app.example.com": {},
		"http://localhost:3000":   {},
	}
	if !reflect.DeepEqual(allowed, wantAllowed) {
		t.Fatalf("NewAllowlist = %v; want %v", allowed, wantAllowed)
	}

	cases := []struct {
		name        string
		values      []string
		allowlist   map[string]struct{}
		wantOrigin  string
		wantPresent bool
		wantOK      bool
	}{
		{"absent_origin", nil, allowed, "", false, true},
		{"absent_origin_empty_slice", []string{}, allowed, "", false, true},
		{"absent_origin_nil_allowlist", nil, nil, "", false, true},
		{"allowed_canonical", []string{"https://app.example.com"}, allowed, "https://app.example.com", true, true},
		{"allowed_with_port", []string{"http://localhost:3000"}, allowed, "http://localhost:3000", true, true},
		{"not_listed", []string{"https://evil.example.com"}, allowed, "", true, false},
		{"empty_allowlist_present_origin", []string{"https://app.example.com"}, nil, "", true, false},
		{"uppercase_scheme_mismatch", []string{"HTTPS://app.example.com"}, allowed, "", true, false},
		{"uppercase_host_mismatch", []string{"https://App.example.com"}, allowed, "", true, false},
		{"whitespace_rejected", []string{" https://app.example.com"}, allowed, "", true, false},
		{"trailing_slash_rejected", []string{"https://app.example.com/"}, allowed, "", true, false},
		{"null_rejected", []string{"null"}, map[string]struct{}{"null": {}}, "", true, false},
		{"empty_value_rejected", []string{""}, allowed, "", true, false},
		{"invalid_origin_rejected", []string{"https://app.example.com:0"}, allowed, "", true, false},
		{"multiple_identical_origins_rejected", []string{"https://app.example.com", "https://app.example.com"}, allowed, "", true, false},
		{"multiple_mixed_origins_rejected", []string{"https://app.example.com", "https://evil.example.com"}, allowed, "", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			origin, present, ok := MatchExact(tc.values, tc.allowlist)
			if origin != tc.wantOrigin || present != tc.wantPresent || ok != tc.wantOK {
				t.Fatalf("MatchExact(%q, allowlist) = %q, %v, %v; want %q, %v, %v",
					tc.values, origin, present, ok, tc.wantOrigin, tc.wantPresent, tc.wantOK)
			}
		})
	}
}
