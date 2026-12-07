//go:build linux

package f3

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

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

// clientUsage samples all threads in the co-located sender/reader process.
func clientUsage() map[string]any {
	detail := Rusage()
	if data, err := os.ReadFile("/proc/self/statm"); err == nil {
		fields := strings.Fields(string(data))
		if len(fields) > 1 {
			if pages, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
				detail["rss_kb"] = pages * int64(os.Getpagesize()) / 1024
			}
		}
	}
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		// ReadDir temporarily opens a descriptor for the directory itself.
		detail["open_fds"] = len(entries) - 1
	}
	return detail
}
