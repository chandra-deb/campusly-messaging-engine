package storage

import (
	"errors"
	"regexp"
	"testing"
)

const hashMessageID = "01234567-89ab-4cde-8f01-23456789abcd"

// The digests were computed independently of this package from the documented
// frame. Changing any of them breaks retries of already stored messages.
func TestComputeSendHashGolden(t *testing.T) {
	reply := func(n int64) *int64 { return &n }
	for _, tc := range []struct {
		name     string
		text     string
		replyTo  *int64
		mentions []string
		meta     []byte
		want     string
	}{
		{"text only", "hello", nil, nil, nil, "c6bafb8bd5ce91f210c0f0ee48bf5f8ba7a86a3301aa65ef41f91b9d80f75bbb"},
		{"multibyte text with reply", "héllo ✓\n", reply(7), []string{}, []byte{}, "572ccfa122bf3988bd727ae91be0eb3325c169948dd090a81591e42984e646c2"},
		{"sorted mentions", "hi", reply(1), []string{"agent:b", "human:a"}, nil, "e1287fad06b9d7b9f45040b8f34147dd7f763b32d2d40364a8ccb1d08d3f3858"},
		{"empty object metadata", "hi", nil, nil, []byte(`{}`), "547d39e8d27c29c53e878e2e29999e0843f541f087792315dd28272b333d7fca"},
		{"every field", "hi", reply(9223372036854775807), []string{"service:s"}, []byte(`{"a":1,"b":[true,null,"x"]}`), "7ef131d9f2380a2a728f1df7ad9775f1463db13666aa5ec896aea0a8fec8cb27"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ComputeSendHash(hashMessageID, tc.text, tc.replyTo, tc.mentions, tc.meta)
			if err != nil || got != tc.want {
				t.Fatalf("ComputeSendHash = %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}

func TestComputeSendHashSeparatesFields(t *testing.T) {
	zero := int64(0)
	hash := func(id, text string, replyTo *int64, mentions []string, meta []byte) string {
		t.Helper()
		sum, err := ComputeSendHash(id, text, replyTo, mentions, meta)
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	seen := map[string]int{}
	for i, sum := range []string{
		hash(hashMessageID, "ab", nil, nil, nil),
		hash(hashMessageID, "a", nil, []string{"b"}, nil),
		hash(hashMessageID, "ab", &zero, nil, nil),
		hash(hashMessageID, "ab", nil, []string{"x", "y"}, nil),
		hash(hashMessageID, "ab", nil, []string{"xy"}, nil),
		hash(hashMessageID, "ab", nil, nil, []byte(`{}`)),
		hash("11234567-89ab-4cde-8f01-23456789abcd", "ab", nil, nil, nil),
	} {
		if previous, ok := seen[sum]; ok {
			t.Errorf("inputs %d and %d have the same digest", previous, i)
		}
		seen[sum] = i
	}
	// The ID is hashed as its 16 bytes, so its spelling does not matter.
	if hash("01234567-89AB-4CDE-8F01-23456789ABCD", "ab", nil, nil, nil) != hash(hashMessageID, "ab", nil, nil, nil) {
		t.Error("UUID case changed the digest")
	}
}

func TestComputeSendHashRejectsInvalidID(t *testing.T) {
	for _, id := range []string{"", "message", "0123456789ab4cde8f0123456789abcd", "0123456z-89ab-4cde-8f01-23456789abcd", hashMessageID + "0"} {
		if sum, err := ComputeSendHash(id, "text", nil, nil, nil); !errors.Is(err, ErrInvalid) || sum != "" {
			t.Errorf("ComputeSendHash(%q) = %q, %v, want ErrInvalid", id, sum, err)
		}
	}
}

func TestNewUUID(t *testing.T) {
	pattern := regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
	seen := map[string]bool{}
	for range 1000 {
		id, err := newUUID()
		if err != nil || !pattern.MatchString(id) || seen[id] {
			t.Fatalf("newUUID = %q, %v (duplicate %t)", id, err, seen[id])
		}
		seen[id] = true
	}
}
