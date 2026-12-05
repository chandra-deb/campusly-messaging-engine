//go:build linux

package f3

import "syscall"

// Rusage records the harness process CPU and peak RSS for the run evidence.
func Rusage() map[string]any {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return map[string]any{"error": "getrusage"}
	}
	return map[string]any{
		"utime_ns":  int64(usage.Utime.Sec)*1_000_000_000 + int64(usage.Utime.Usec)*1_000,
		"stime_ns":  int64(usage.Stime.Sec)*1_000_000_000 + int64(usage.Stime.Usec)*1_000,
		"maxrss_kb": usage.Maxrss,
	}
}
