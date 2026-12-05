//go:build linux

// Package f3 implements the F3.1 measurement harness. It is intentionally
// separate from the service packages: the generator and readers are clients,
// not part of the messaging runtime.
package f3

import (
	"fmt"
	"syscall"
	"unsafe"
)

// CLOCK_MONOTONIC is 1 on Linux. It is system-wide, so separate generator and
// reader processes on the same host can compare absolute timestamps.
const clockMonotonic = 1

// MonotonicNS returns the host's CLOCK_MONOTONIC reading in nanoseconds.
// It panics only if the kernel rejects a valid clock id, which would make the
// measurement meaningless.
func MonotonicNS() int64 {
	var ts syscall.Timespec
	_, _, errno := syscall.Syscall(
		syscall.SYS_CLOCK_GETTIME,
		uintptr(clockMonotonic),
		uintptr(unsafe.Pointer(&ts)),
		0,
	)
	if errno != 0 {
		panic(fmt.Sprintf("clock_gettime(CLOCK_MONOTONIC): %v", errno))
	}
	return int64(ts.Sec)*1_000_000_000 + int64(ts.Nsec)
}
