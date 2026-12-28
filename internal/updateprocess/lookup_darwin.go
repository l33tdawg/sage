//go:build darwin

package updateprocess

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// Darwin's SZOMB state. A zombie retained an exited process's PID and start
// time, but it can never finish the update or start its replacement.
const darwinZombieState = 5

// ForPID returns the kernel start identity for an exact running process.
func ForPID(pid int) (Identity, error) {
	return Lookup(pid)
}

// Lookup reads the process start time from kern.proc.pid. The numeric PID is
// combined with this value by the caller so a later PID reuse cannot look like
// the still-running updater.
func Lookup(pid int) (Identity, error) {
	// kern.proc.pid returns zero records once the child has been reaped.
	// SysctlKinfoProc turns that normal result into EIO, causing the helper
	// to exit before its handoff grace period. Preserve real lookup errors.
	records, err := unix.SysctlKinfoProcSlice("kern.proc.pid", pid)
	if err != nil {
		if errors.Is(err, unix.ESRCH) || errors.Is(err, unix.ENOENT) {
			return Identity{}, ErrGone
		}
		return Identity{}, fmt.Errorf("inspect process %d start identity: %w", pid, err)
	}
	if len(records) == 0 {
		return Identity{}, ErrGone
	}
	if len(records) != 1 || int(records[0].Proc.P_pid) != pid {
		return Identity{}, fmt.Errorf("unexpected process identity for %d", pid)
	}
	info := &records[0]
	if info.Proc.P_stat == darwinZombieState {
		return Identity{}, ErrGone
	}
	return Identity{
		Sec:  info.Proc.P_starttime.Sec,
		Usec: info.Proc.P_starttime.Usec,
	}, nil
}
