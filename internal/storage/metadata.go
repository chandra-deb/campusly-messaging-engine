package storage

import (
	"bytes"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"unicode/utf8"
)

// Metadata bounds. The top-level object has depth 1, and every value counts as
// a node, including the top-level object and each container.
const (
	maxMetadataDepth    = 6
	maxMetadataKeys     = 64
	maxMetadataKeyBytes = 64
	maxMetadataArray    = 64
	maxMetadataNodes    = 128
	maxMetadataBytes    = 4096
	maxSafeInteger      = 1<<53 - 1
)

var metadataInteger = regexp.MustCompile("^-?(0|[1-9][0-9]*)$")

// CanonicalizeMetadata validates client metadata and returns its one canonical
// encoding: compact, object keys sorted bytewise, and no HTML escaping. Absent
// metadata returns nil. Anything else must be a bounded JSON object without
// duplicate keys, NUL, unpaired surrogates or non-integer numbers, or the
// result is ErrInvalid.
func CanonicalizeMetadata(raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 || !json.Valid(raw) || !validUnicodeEscapes(raw) {
		return nil, ErrInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	parser := metadataParser{decoder: decoder}
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil, ErrInvalid
	}
	value, err := parser.value(token, 0)
	if err != nil {
		return nil, err
	}
	canonical := appendCanonicalJSON(nil, value)
	if len(canonical) > maxMetadataBytes {
		return nil, ErrInvalid
	}
	return canonical, nil
}

// storedMetadata restores the canonical encoding of a jsonb value, which
// PostgreSQL returns with its own key order and spacing. It applies no bounds:
// those were enforced when the value was written.
func storedMetadata(raw []byte) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return appendCanonicalJSON(nil, value), nil
}

// validUnicodeEscapes rejects \u0000 and unpaired UTF-16 surrogate escapes. It
// reads the raw bytes because encoding/json silently turns a lone surrogate
// into U+FFFD. raw must be valid JSON, so backslashes occur only inside
// strings and every escape is complete.
func validUnicodeEscapes(raw []byte) bool {
	// escape returns the code unit of the \uXXXX escape starting at i, if any.
	escape := func(i int) (uint64, bool) {
		if i+6 > len(raw) || raw[i] != '\\' || raw[i+1] != 'u' {
			return 0, false
		}
		unit, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
		return unit, err == nil
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		unit, unicodeEscape := escape(i)
		if !unicodeEscape {
			i++ // Skip the escaped character, which may itself be a backslash.
			continue
		}
		i += 5
		switch {
		case unit == 0 || (unit >= 0xDC00 && unit <= 0xDFFF):
			return false
		case unit >= 0xD800 && unit <= 0xDBFF:
			low, ok := escape(i + 1)
			if !ok || low < 0xDC00 || low > 0xDFFF {
				return false
			}
			i += 6
		}
	}
	return true
}

type metadataParser struct {
	decoder     *json.Decoder
	keys, nodes int
}

// value converts the value that starts with token, found depth containers deep.
func (p *metadataParser) value(token json.Token, depth int) (any, error) {
	if p.nodes++; p.nodes > maxMetadataNodes {
		return nil, ErrInvalid
	}
	switch v := token.(type) {
	case json.Delim:
		if depth++; depth > maxMetadataDepth {
			return nil, ErrInvalid
		}
		switch v {
		case '{':
			return p.object(depth)
		case '[':
			return p.array(depth)
		}
		return nil, ErrInvalid
	case json.Number:
		if !metadataInteger.MatchString(v.String()) {
			return nil, ErrInvalid
		}
		n, err := strconv.ParseInt(v.String(), 10, 64)
		if err != nil || n < -maxSafeInteger || n > maxSafeInteger {
			return nil, ErrInvalid
		}
		return n, nil
	default: // string, bool or nil
		return v, nil
	}
}

func (p *metadataParser) next(depth int) (any, error) {
	token, err := p.decoder.Token()
	if err != nil {
		return nil, ErrInvalid
	}
	return p.value(token, depth)
}

func (p *metadataParser) object(depth int) (any, error) {
	object := map[string]any{}
	for p.decoder.More() {
		token, err := p.decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || key == "" || len(key) > maxMetadataKeyBytes {
			return nil, ErrInvalid
		}
		if _, duplicate := object[key]; duplicate {
			return nil, ErrInvalid
		}
		if p.keys++; p.keys > maxMetadataKeys {
			return nil, ErrInvalid
		}
		if object[key], err = p.next(depth); err != nil {
			return nil, err
		}
	}
	if _, err := p.decoder.Token(); err != nil {
		return nil, ErrInvalid
	}
	return object, nil
}

func (p *metadataParser) array(depth int) (any, error) {
	array := []any{}
	for p.decoder.More() {
		if len(array) == maxMetadataArray {
			return nil, ErrInvalid
		}
		value, err := p.next(depth)
		if err != nil {
			return nil, err
		}
		array = append(array, value)
	}
	if _, err := p.decoder.Token(); err != nil {
		return nil, ErrInvalid
	}
	return array, nil
}

func appendCanonicalJSON(out []byte, value any) []byte {
	switch v := value.(type) {
	case map[string]any:
		keys := make([]string, 0, len(v))
		for key := range v {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		out = append(out, '{')
		for i, key := range keys {
			if i > 0 {
				out = append(out, ',')
			}
			out = append(appendCanonicalString(out, key), ':')
			out = appendCanonicalJSON(out, v[key])
		}
		return append(out, '}')
	case []any:
		out = append(out, '[')
		for i, element := range v {
			if i > 0 {
				out = append(out, ',')
			}
			out = appendCanonicalJSON(out, element)
		}
		return append(out, ']')
	case string:
		return appendCanonicalString(out, v)
	case int64:
		return strconv.AppendInt(out, v, 10)
	case json.Number:
		return append(out, v...)
	case bool:
		return strconv.AppendBool(out, v)
	default:
		return append(out, "null"...)
	}
}

// appendCanonicalString escapes only what JSON requires: quotes, backslashes
// and C0 controls.
func appendCanonicalString(out []byte, s string) []byte {
	const digits = "0123456789abcdef"
	out = append(out, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"', '\\':
			out = append(out, '\\', c)
		case '\b':
			out = append(out, '\\', 'b')
		case '\f':
			out = append(out, '\\', 'f')
		case '\n':
			out = append(out, '\\', 'n')
		case '\r':
			out = append(out, '\\', 'r')
		case '\t':
			out = append(out, '\\', 't')
		default:
			if c < 0x20 {
				out = append(out, '\\', 'u', '0', '0', digits[c>>4], digits[c&0x0f])
				continue
			}
			out = append(out, c)
		}
	}
	return append(out, '"')
}
