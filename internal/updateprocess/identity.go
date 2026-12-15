// Package updateprocess identifies the running macOS updater without trusting
// a numeric PID, which the kernel can reuse after the original process exits.
package updateprocess

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// ErrGone means the requested process no longer exists or is a zombie.
var ErrGone = errors.New("tracked process is gone")

// Identity is the kernel start time of one process.
type Identity struct {
	Sec  int64
	Usec int32
}

// Lookup returns one process's current start identity.
type LookupFunc func(pid int) (Identity, error)

// String encodes an identity for the helper's private command-line contract.
func (identity Identity) String() string {
	return fmt.Sprintf("%d:%d", identity.Sec, identity.Usec)
}

// Parse decodes an identity produced by Identity.String.
func Parse(raw string) (Identity, error) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 2 {
		return Identity{}, errors.New("process start identity must be SEC:USEC")
	}
	sec, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || sec <= 0 {
		return Identity{}, errors.New("process start identity has invalid seconds")
	}
	usec, err := strconv.ParseInt(parts[1], 10, 32)
	if err != nil || usec < 0 || usec >= 1_000_000 {
		return Identity{}, errors.New("process start identity has invalid microseconds")
	}
	return Identity{Sec: sec, Usec: int32(usec)}, nil
}

// Current returns the start identity of the calling process.
func Current() (Identity, error) {
	return ForPID(os.Getpid())
}
