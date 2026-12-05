//go:build !linux

package f3

import "time"

// MonotonicNS is a compilation fallback only. F3.1 measurement requires Linux,
// where clock_linux.go uses CLOCK_MONOTONIC. Do not use this fallback for a
// reported result.
func MonotonicNS() int64 { return time.Now().UnixNano() }
