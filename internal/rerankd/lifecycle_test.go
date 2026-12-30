//go:build !windows

package rerankd

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Re-execute this test binary as a loopback-only, slow-to-exit llama-server.
// No installed runtime, weights, network download or real profile is needed.
func TestMain(m *testing.M) {
	dir := os.Getenv("TEST_RERANKD_FIXTURE")
	if dir == "" || filepath.Base(os.Args[0]) != binaryName {
		os.Exit(m.Run())
	}
	var port string
	for i, arg := range os.Args {
		if arg == "--port" && i+1 < len(os.Args) {
			port = os.Args[i+1]
		}
	}
	if port == "" {
		os.Exit(2)
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	ln, err := net.Listen("tcp4", "127.0.0.1:"+port)
	if err != nil {
		os.Exit(3)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(w, "OK") })
	mux.HandleFunc("/v1/rerank", func(w http.ResponseWriter, _ *http.Request) {
		if _, err := os.Stat(filepath.Join(dir, "unavailable")); err == nil {
			http.Error(w, "warming up", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprint(w, `{"results":[{"index":0,"relevance_score":0.75}]}`)
	})
	server := http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(ln) }()
	select {
	case <-term:
		// Simulate a server that still answers requests while draining.
		time.Sleep(300 * time.Millisecond)
		for until := time.Now().Add(10 * time.Second); time.Now().Before(until); {
			if _, err := os.Stat(filepath.Join(dir, "draining")); err != nil {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
	case <-time.After(20 * time.Second):
	}
	_ = server.Close()
	os.Exit(0)
}

func testSidecar(t *testing.T) *Manager {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TEST_RERANKD_FIXTURE", dir)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	mgr, err := NewAtPort(dir, ln.Addr().(*net.TCPAddr).Port)
	require.NoError(t, err)
	require.NoError(t, ln.Close())
	require.NoError(t, os.MkdirAll(mgr.engineDir(), 0700))
	require.NoError(t, os.MkdirAll(filepath.Dir(mgr.ModelPath()), 0700))
	modelSize := modelWantSize
	modelWantSize = 1
	t.Cleanup(func() { modelWantSize = modelSize })
	require.NoError(t, os.WriteFile(mgr.ModelPath(), []byte("x"), 0600))
	exe, err := os.Executable()
	require.NoError(t, err)
	data, err := os.ReadFile(exe)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(mgr.managedBinaryPath(), data, 0700))
	bin, found := mgr.BinaryPath()
	require.True(t, found)
	require.Equal(t, mgr.managedBinaryPath(), bin)
	t.Cleanup(func() { require.NoError(t, mgr.Stop()) })
	return mgr
}

func TestRestartDoesNotAdoptDrainingChild(t *testing.T) {
	mgr := testSidecar(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	_, err := mgr.Start(ctx)
	require.NoError(t, err)
	first, err := os.ReadFile(mgr.pidFilePath())
	require.NoError(t, err)
	require.NoError(t, mgr.Stop())
	require.False(t, mgr.Probe(ctx), "Stop returned while the old process was still serving")
	_, err = mgr.Start(ctx)
	require.NoError(t, err)
	second, err := os.ReadFile(mgr.pidFilePath())
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	require.True(t, mgr.Probe(ctx))
}

func TestStartWaitsForRankingNotJustHealth(t *testing.T) {
	mgr := testSidecar(t)
	require.NoError(t, os.WriteFile(filepath.Join(mgr.dataDir, "unavailable"), nil, 0600))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := mgr.Start(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoFileExists(t, mgr.pidFilePath())
}

func TestStopWaitsForAdoptedSidecar(t *testing.T) {
	owner := testSidecar(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := owner.Start(ctx)
	require.NoError(t, err)
	before, err := os.ReadFile(owner.pidFilePath())
	require.NoError(t, err)
	// A fresh manager has a PID file but no child Wait handle.
	adopted, err := NewAtPort(owner.dataDir, owner.port)
	require.NoError(t, err)
	_, err = adopted.Start(ctx)
	require.NoError(t, err)
	after, err := os.ReadFile(owner.pidFilePath())
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, adopted.Stop())
	require.False(t, adopted.Probe(ctx))
	require.NoFileExists(t, owner.pidFilePath())
}

func TestStopReapsUnwaitedDirectChildAfterExecAdoption(t *testing.T) {
	// Simulate a llama-server direct child surviving syscall.Exec: no cmd.Wait()
	// reaper goroutine exists in the new process, so stopping it would leave a
	// zombie (Z) unless pidIsLlamaServer reaps with Wait4(WNOHANG) and ignores Z.
	mgr := testSidecar(t)
	cmd := exec.Command(mgr.managedBinaryPath(), "--port", strconv.Itoa(mgr.port))
	cmd.SysProcAttr = sidecarSysProcAttr()
	require.NoError(t, cmd.Start())
	pid := cmd.Process.Pid
	t.Cleanup(func() {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		_ = syscall.Kill(pid, syscall.SIGKILL)
		var ws syscall.WaitStatus
		_, _ = syscall.Wait4(pid, &ws, 0, nil)
	})
	require.NoError(t, os.WriteFile(mgr.pidFilePath(), []byte(strconv.Itoa(pid)), 0600))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.Eventually(t, func() bool { return mgr.Probe(ctx) }, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, mgr.Stop())
	require.False(t, mgr.Probe(ctx))
	require.NoFileExists(t, mgr.pidFilePath())
	require.ErrorIs(t, syscall.Kill(pid, 0), syscall.ESRCH, "adopted direct child zombie must be reaped")
}

func TestAdoptedStopKeepsPIDWhenProcessLookupFails(t *testing.T) {
	owner := testSidecar(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := owner.Start(ctx)
	require.NoError(t, err)
	before, err := os.ReadFile(owner.pidFilePath())
	require.NoError(t, err)
	adopted, err := NewAtPort(owner.dataDir, owner.port)
	require.NoError(t, err)

	// Model a service that cannot run ps. Lack of an answer does not
	// establish either that the child is gone or that it is safe to stop.
	t.Setenv("PATH", t.TempDir())
	require.Error(t, adopted.Stop())
	after, err := os.ReadFile(owner.pidFilePath())
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.True(t, adopted.Probe(ctx))
}

func TestStopWhileBootLoadsModel(t *testing.T) {
	mgr := testSidecar(t)
	require.NoError(t, os.WriteFile(filepath.Join(mgr.dataDir, "unavailable"), nil, 0600))
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	started := make(chan error, 1)
	go func() { _, err := mgr.Start(ctx); started <- err }()
	require.Eventually(t, func() bool { _, err := os.Stat(mgr.pidFilePath()); return err == nil }, 3*time.Second, 10*time.Millisecond)
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Stop() }()
	select {
	case err := <-stopped:
		require.Error(t, err, "a model is still starting")
	case <-time.After(time.Second):
		t.Error("stop blocked behind the entire model startup")
	}
	cancel()
	require.ErrorIs(t, <-started, context.Canceled)
}

func TestProbeDoesNotAcceptDrainingProcess(t *testing.T) {
	mgr := testSidecar(t)
	hold := filepath.Join(mgr.dataDir, "draining")
	require.NoError(t, os.WriteFile(hold, nil, 0600))
	t.Cleanup(func() { _ = os.Remove(hold) })
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	_, err := mgr.Start(ctx)
	require.NoError(t, err)
	require.Error(t, mgr.Stop())
	require.FileExists(t, mgr.pidFilePath())
	require.False(t, mgr.Probe(ctx), "a still-responding process is not ready once termination starts")
	require.NoError(t, os.Remove(hold))
	require.NoError(t, mgr.Stop())
	require.NoFileExists(t, mgr.pidFilePath())
}
