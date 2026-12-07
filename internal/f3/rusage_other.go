//go:build !linux

package f3

// Rusage is a compilation fallback only. F3.1 measurement requires Linux.
func Rusage() map[string]any { return map[string]any{"error": "unsupported"} }

func clientUsage() map[string]any { return Rusage() }
