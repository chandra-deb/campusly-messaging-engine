package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// objectWithKeys builds an object with n distinct integer members.
func objectWithKeys(n int) string {
	members := make([]string, n)
	for i := range members {
		members[i] = fmt.Sprintf(`"k%02d":%d`, i, i)
	}
	return "{" + strings.Join(members, ",") + "}"
}

func arrayOf(n int) string {
	return "[" + strings.TrimSuffix(strings.Repeat("1,", n), ",") + "]"
}

// nested builds an object of the given container depth.
func nested(depth int, open, close string) string {
	return `{"a":` + strings.Repeat(open, depth-1) + "1" + strings.Repeat(close, depth-1) + "}"
}

func TestCanonicalizeMetadata(t *testing.T) {
	for _, tc := range []struct{ name, raw, want string }{
		{"empty object", " {\n} ", `{}`},
		{"sorted bytewise and compact", "{ \"b\" : 2 ,\n \"a\" : [ 1 , {\"z\":null,\"Z\":true,\"é\":false} ] }", `{"a":[1,{"Z":true,"z":null,"é":false}],"b":2}`},
		{"no HTML escaping", `{"a":"<b>&<\/"}`, `{"a":"<b>&</"}`},
		{"line separators stay raw", `{"a":"\u2028\u2029"}`, "{\"a\":\"\u2028\u2029\"}"},
		{"required escapes", `{"a":"\"\\\b\f\n\r\t\u0001\u001F"}`, `{"a":"\"\\\b\f\n\r\t\u0001\u001f"}`},
		{"surrogate pair", `{"a":"\ud83d\ude00"}`, `{"a":"😀"}`},
		{"escaped backslash before u0000", `{"a":"\\u0000"}`, `{"a":"\\u0000"}`},
		{"escaped backslash before surrogate", `{"a":"\\ud800"}`, `{"a":"\\ud800"}`},
		{"safe integer bounds", `{"max":9007199254740991,"min":-9007199254740991}`, `{"max":9007199254740991,"min":-9007199254740991}`},
		{"negative zero", `{"a":-0}`, `{"a":0}`},
		{"maximum object depth", nested(6, `{"a":`, "}"), nested(6, `{"a":`, "}")},
		{"maximum array depth", nested(6, "[", "]"), nested(6, "[", "]")},
		{"maximum keys", objectWithKeys(64), objectWithKeys(64)},
		{"maximum key length", `{"` + strings.Repeat("k", 64) + `":1}`, `{"` + strings.Repeat("k", 64) + `":1}`},
		{"maximum array length", `{"a":` + arrayOf(64) + `}`, `{"a":` + arrayOf(64) + `}`},
		// The object, both arrays and their elements are 128 nodes.
		{"maximum nodes", `{"a":` + arrayOf(64) + `,"b":` + arrayOf(61) + `}`, `{"a":` + arrayOf(64) + `,"b":` + arrayOf(61) + `}`},
		{"maximum canonical bytes", `{"k":"` + strings.Repeat("a", 4088) + `"}`, `{"k":"` + strings.Repeat("a", 4088) + `"}`},
		{"bound applies to the canonical form", "{" + strings.Repeat(" ", 8000) + "}", `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := CanonicalizeMetadata(json.RawMessage(tc.raw))
			if err != nil || string(got) != tc.want {
				t.Fatalf("CanonicalizeMetadata = %q, %v, want %q", got, err, tc.want)
			}
			again, err := CanonicalizeMetadata(got)
			if err != nil || string(again) != tc.want {
				t.Fatalf("not idempotent: %q, %v", again, err)
			}
		})
	}
	for _, raw := range []json.RawMessage{nil, {}} {
		if got, err := CanonicalizeMetadata(raw); err != nil || got != nil {
			t.Errorf("absent metadata = %q, %v, want nil", got, err)
		}
	}
}

func TestCanonicalizeMetadataRejects(t *testing.T) {
	for _, tc := range []struct{ name, raw string }{
		{"whitespace only", "  "},
		{"null", "null"},
		{"array", "[]"},
		{"string", `"a"`},
		{"number", "1"},
		{"boolean", "true"},
		{"malformed", `{"a":}`},
		{"trailing comma", `{"a":1,}`},
		{"missing comma", `{"a":[1 2]}`},
		{"second value", `{} {}`},
		{"trailing garbage", `{}x`},
		{"extra brace", `{}}`},
		{"duplicate key", `{"a":1,"a":2}`},
		{"escaped duplicate key", `{"a":1,"\u0061":2}`},
		{"nested duplicate key", `{"a":[{"b":1,"b":1}]}`},
		{"fraction", `{"a":1.0}`},
		{"exponent", `{"a":1e3}`},
		{"capital exponent", `{"a":1E3}`},
		{"leading zero", `{"a":01}`},
		{"unsafe integer", `{"a":9007199254740992}`},
		{"unsafe negative integer", `{"a":-9007199254740992}`},
		{"int64 overflow", `{"a":9223372036854775808}`},
		{"raw NUL", "{\"a\":\"\x00\"}"},
		{"raw control character", "{\"a\":\"\x01\"}"},
		{"escaped NUL value", `{"a":"x\u0000"}`},
		{"escaped NUL key", `{"\u0000":1}`},
		{"escaped NUL after escaped backslash", `{"a":"\\\u0000"}`},
		{"lone high surrogate", `{"a":"\ud800"}`},
		{"lone low surrogate", `{"a":"\udfff"}`},
		{"lone surrogate key", `{"\uD800":1}`},
		{"reversed surrogate pair", `{"a":"\ude00\ud83d"}`},
		{"high surrogate then text", `{"a":"\ud800abcdef"}`},
		{"high surrogate then BMP escape", `{"a":"\ud800\u0041"}`},
		{"two high surrogates", `{"a":"\ud800\ud800\udc00"}`},
		{"invalid UTF-8", "{\"a\":\"\xff\"}"},
		{"encoded surrogate bytes", "{\"a\":\"\xed\xa0\x80\"}"},
		{"object too deep", nested(7, `{"a":`, "}")},
		{"array too deep", nested(7, "[", "]")},
		{"too many keys", objectWithKeys(65)},
		{"too many keys across objects", `{"a":` + objectWithKeys(32) + `,"b":` + objectWithKeys(31) + `}`},
		{"empty key", `{"":1}`},
		{"long key", `{"` + strings.Repeat("k", 65) + `":1}`},
		{"long multibyte key", `{"` + strings.Repeat("é", 33) + `":1}`},
		{"long array", `{"a":` + arrayOf(65) + `}`},
		{"too many nodes", `{"a":` + arrayOf(64) + `,"b":` + arrayOf(62) + `}`},
		{"too many canonical bytes", `{"k":"` + strings.Repeat("a", 4089) + `"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := CanonicalizeMetadata(json.RawMessage(tc.raw)); !errors.Is(err, ErrInvalid) || got != nil {
				t.Fatalf("CanonicalizeMetadata = %q, %v, want ErrInvalid", got, err)
			}
		})
	}
}

// PostgreSQL returns jsonb with its own key order and spacing.
func TestStoredMetadata(t *testing.T) {
	got, err := storedMetadata([]byte(`{"b": "<", "aa": [1, {"d": null, "c": true}]}`))
	if want := `{"aa":[1,{"c":true,"d":null}],"b":"<"}`; err != nil || string(got) != want {
		t.Fatalf("storedMetadata = %s, %v, want %s", got, err, want)
	}
	if got, err := storedMetadata(nil); err != nil || got != nil {
		t.Fatalf("storedMetadata(nil) = %s, %v", got, err)
	}
}
