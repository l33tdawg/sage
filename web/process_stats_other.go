//go:build !unix && !windows

package web

import "time"

func readProcessCPUTime() (time.Duration, bool) {
	return 0, false
}
