package f3

import "testing"

func TestMonotonicNSIsNonDecreasing(t *testing.T) {
	first := MonotonicNS()
	second := MonotonicNS()
	if second < first {
		t.Fatalf("monotonic clock went backwards: %d -> %d", first, second)
	}
}
