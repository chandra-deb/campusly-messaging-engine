// Package origin parses canonical web origins and matches them exactly for
// HTTP CORS and WebSocket admission checks.
package origin

import (
	"errors"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
)

var (
	hostName         = regexp.MustCompile("^[A-Za-z0-9_-]+(\\.[A-Za-z0-9_-]+)*\\.?$")
	errInvalidOrigin = errors.New("invalid origin")
)

// CanonicalOrigin validates raw as an http or https origin with an optional
// decimal port that does not start with zero, and returns its canonical
// lowercase form.
func CanonicalOrigin(raw string) (string, error) {
	scheme, authority, ok := strings.Cut(raw, "://")
	scheme = strings.ToLower(scheme)
	if !ok || (scheme != "http" && scheme != "https") {
		return "", errInvalidOrigin
	}

	var port string
	if strings.HasPrefix(authority, "[") {
		host, suffix, ok := strings.Cut(authority[1:], "]")
		ip, err := netip.ParseAddr(host)
		if !ok || err != nil || !ip.Is6() || ip.Zone() != "" || (suffix != "" && !strings.HasPrefix(suffix, ":")) {
			return "", errInvalidOrigin
		}
		port = suffix
	} else {
		host, digits, hasPort := strings.Cut(authority, ":")
		if !hostName.MatchString(host) {
			return "", errInvalidOrigin
		}
		if hasPort {
			port = ":" + digits
		}
	}
	if port != "" {
		digits := port[1:]
		if len(digits) == 0 || digits[0] == '0' || strings.IndexFunc(digits, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
			return "", errInvalidOrigin
		}
		if _, err := strconv.ParseUint(digits, 10, 16); err != nil {
			return "", errInvalidOrigin
		}
	}
	return scheme + "://" + strings.ToLower(authority), nil
}

// ParseAllowedOrigins parses a comma-separated origin allowlist, trimming
// entries, canonicalizing them, and preserving first-seen order without
// duplicates. An empty input yields a nil allowlist and no error.
func ParseAllowedOrigins(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	origins := make([]string, 0)
	seen := make(map[string]struct{})
	for entry := range strings.SplitSeq(raw, ",") {
		origin, err := CanonicalOrigin(strings.TrimSpace(entry))
		if err != nil {
			return nil, err
		}
		if _, ok := seen[origin]; !ok {
			origins = append(origins, origin)
			seen[origin] = struct{}{}
		}
	}
	return origins, nil
}

// NewAllowlist builds an exact-match allowlist keyed by canonical origin.
// Invalid entries are ignored so they can never authorize a request.
func NewAllowlist(origins []string) map[string]struct{} {
	allowed := make(map[string]struct{}, len(origins))
	for _, raw := range origins {
		canonical, err := CanonicalOrigin(raw)
		if err != nil {
			continue
		}
		allowed[canonical] = struct{}{}
	}
	return allowed
}

// MatchExact checks values (typically all Origin header values) against an
// exact-origin allowlist. Absent Origin is permitted; multiple Origin headers
// and non-canonical, invalid, or unlisted origins are rejected.
func MatchExact(values []string, allowed map[string]struct{}) (origin string, present bool, ok bool) {
	switch len(values) {
	case 0:
		return "", false, true
	case 1:
		canonical, err := CanonicalOrigin(values[0])
		if err != nil || canonical != values[0] {
			return "", true, false
		}
		if _, found := allowed[canonical]; !found {
			return "", true, false
		}
		return canonical, true, true
	default:
		return "", true, false
	}
}
