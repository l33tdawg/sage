//go:build darwin

package updateprocess

import (
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLookupReturnsStableIdentityForCurrentProcess(t *testing.T) {
	first, err := Current()
	require.NoError(t, err)
	second, err := ForPID(os.Getpid())
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.Greater(t, first.Sec, int64(0))
}

func TestLookupTreatsZombieProcessAsGone(t *testing.T) {
	command := exec.Command("/bin/sh", "-c", "exit 0")
	require.NoError(t, command.Start())
	t.Cleanup(func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	})
	pid := command.Process.Pid
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, err := Lookup(pid)
		if errors.Is(err, ErrGone) {
			require.NoError(t, command.Wait())
			return
		}
		require.NoError(t, err)
		if time.Now().After(deadline) {
			t.Fatalf("exited child %d remained visible as running", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
