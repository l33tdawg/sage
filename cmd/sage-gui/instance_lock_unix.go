//go:build !windows

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"

	"golang.org/x/sys/unix"
)

const instanceLockFDEnv = "SAGE_INSTANCE_LOCK_FD"

type instanceLock struct{ file *os.File }

// acquireInstanceLock holds an OS advisory lock for the entire serve process.
// The descriptor is deliberately inherited across the coordinated syscall.Exec
// handoff, closing the health/PID restart gap where a second launcher could
// otherwise open the same stores and ports.
func acquireInstanceLock(sageHome string) (*instanceLock, error) {
	if err := os.MkdirAll(sageHome, 0700); err != nil {
		return nil, fmt.Errorf("create SAGE home for instance lock: %w", err)
	}
	path := filepath.Join(sageHome, "sage.instance.lock")
	if raw := os.Getenv(instanceLockFDEnv); raw != "" {
		fd, err := strconv.Atoi(raw)
		if err == nil && fd >= 3 {
			var fdStat, pathStat unix.Stat_t
			fdStatErr := unix.Fstat(fd, &fdStat)
			pathStatErr := unix.Stat(path, &pathStat)
			if fdStatErr == nil && pathStatErr == nil && fdStat.Mode&unix.S_IFMT == unix.S_IFREG && fdStat.Dev == pathStat.Dev && fdStat.Ino == pathStat.Ino {
				if flockErr := flockInstance(fd, path); flockErr != nil {
					return nil, fmt.Errorf("inherited descriptor does not own the SAGE instance lock: %w", flockErr)
				}
				if _, flagErr := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); flagErr != nil {
					return nil, fmt.Errorf("protect inherited instance lock from child processes: %w", flagErr)
				}
				if unsetErr := os.Unsetenv(instanceLockFDEnv); unsetErr != nil {
					return nil, fmt.Errorf("clear inherited instance lock environment: %w", unsetErr)
				}
				return &instanceLock{file: os.NewFile(uintptr(fd), "sage-instance.lock")}, nil
			}
		}
		return nil, fmt.Errorf("invalid inherited SAGE instance lock")
	}
	flags := os.O_CREATE | os.O_RDWR
	if runtime.GOOS == "darwin" {
		flags |= unix.O_NOFOLLOW
	}
	f, err := os.OpenFile(path, flags, 0600) //nolint:gosec // fixed local runtime file
	if err != nil {
		return nil, fmt.Errorf("open instance lock: %w", err)
	}
	if err = flockInstance(int(f.Fd()), path); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%w: another SAGE node already owns %s: %v", errInstanceLockHeld, path, err)
	}
	return &instanceLock{file: f}, nil
}

func flockInstance(fd int, path string) error {
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	if runtime.GOOS == "darwin" {
		// The process may have opened the old lock just before a restore
		// exchanged homes, then resumed after both locks were released.
		// Only ownership of the lock at the current path permits startup.
		var held, live unix.Stat_t
		if err := unix.Fstat(fd, &held); err != nil {
			return err
		}
		if err := unix.Lstat(path, &live); err != nil {
			return err
		}
		if held.Mode&unix.S_IFMT != unix.S_IFREG || held.Dev != live.Dev || held.Ino != live.Ino {
			return fmt.Errorf("SAGE instance lock changed while acquiring %s", path)
		}
	}
	return nil
}

// PrepareExec exposes the lock descriptor only for the immediate coordinated
// self-exec. During normal runtime it remains CLOEXEC, so Ollama/reranker and
// other child processes cannot accidentally keep the node lock alive.
func (l *instanceLock) PrepareExec() error {
	if l == nil || l.file == nil {
		return fmt.Errorf("instance lock unavailable")
	}
	if _, err := unix.FcntlInt(l.file.Fd(), unix.F_SETFD, 0); err != nil {
		return err
	}
	return os.Setenv(instanceLockFDEnv, strconv.FormatUint(uint64(l.file.Fd()), 10))
}

func (l *instanceLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	_ = unix.Flock(int(l.file.Fd()), unix.LOCK_UN)
	return l.file.Close()
}
