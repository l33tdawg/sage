//go:build windows

package web

import (
	"math"
	"syscall"
	"time"
)

func readProcessCPUTime() (time.Duration, bool) {
	handle, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, false
	}
	var creation, exit, kernel, user syscall.Filetime
	if err := syscall.GetProcessTimes(handle, &creation, &exit, &kernel, &user); err != nil {
		return 0, false
	}
	kernel100ns := filetimeToUint64(kernel)
	user100ns := filetimeToUint64(user)
	if kernel100ns > math.MaxUint64-user100ns {
		return 0, false
	}
	total100ns := kernel100ns + user100ns
	if total100ns > uint64(math.MaxInt64/100) {
		return 0, false
	}
	return time.Duration(total100ns) * 100 * time.Nanosecond, true
}

func filetimeToUint64(ft syscall.Filetime) uint64 {
	return (uint64(ft.HighDateTime) << 32) | uint64(ft.LowDateTime)
}
