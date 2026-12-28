//go:build !windows

package rerankd

import (
	"context"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// sidecarSysProcAttr puts the sidecar in its own process group so a signal
// aimed at the SAGE node's group doesn't take the sidecar down accidentally,
// and so killSidecar can terminate the whole group deliberately.
func sidecarSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// killSidecar terminates the sidecar's process group (falling back to the
// single pid when it leads no group).
func killSidecar(pid int) {
	if err := syscall.Kill(-pid, syscall.SIGTERM); err != nil {
		_ = syscall.Kill(pid, syscall.SIGTERM)
	}
}

// pidIsLlamaServer reports whether pid is still our llama-server process, so an
// adopted-sidecar Stop can't SIGTERM a recycled, unrelated pid. `ps -o comm=`
// prints the process's command basename on both macOS and Linux.
func pidIsLlamaServer(pid int) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-o", "comm=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		// ps also exits nonzero when the process has disappeared. Signal
		// zero checks existence without delivering a signal to this PID.
		if syscall.Kill(pid, 0) == syscall.ESRCH {
			return false, nil
		}
		return false, err
	}
	return filepath.Base(strings.TrimSpace(string(out))) == binaryName, nil
}
