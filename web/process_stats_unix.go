//go:build unix

package web

import (
	"syscall"
	"time"
)

func readProcessCPUTime() (time.Duration, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	userNs := int64(ru.Utime.Sec)*int64(time.Second) + int64(ru.Utime.Usec)*int64(time.Microsecond)
	sysNs := int64(ru.Stime.Sec)*int64(time.Second) + int64(ru.Stime.Usec)*int64(time.Microsecond)
	total := time.Duration(userNs + sysNs)
	if total < 0 {
		return 0, false
	}
	return total, true
}
