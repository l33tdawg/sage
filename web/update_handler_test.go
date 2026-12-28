package web

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/appupdate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSemverGreater(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{"3.6.0", "3.5.0", true},
		{"3.5.0", "3.6.0", false},
		{"3.6.0", "3.6.0", false}, // equal, not greater
		{"3.10.0", "3.9.0", true}, // 10 > 9 (not string compare)
		{"4.0.0", "3.99.99", true},
		{"3.6.1", "3.6.0", true},
		{"3.6.0", "3.6.1", false},
		{"1.0.0", "0.99.0", true},
		{"3.7.0", "3.6.0", true},  // the real scenario: latest > current
		{"3.5.0", "3.5.0", false}, // same version
		{"dev", "3.6.0", false},
		{"3.6.0-rc1", "3.5.0", true},
		{"v12.0.0", "12.0.0-beta.2", true},
		{"12.0.0-beta.2", "v12.0.0", false},
		{"12.0.0-beta.10", "12.0.0-beta.2", true},
		{"v12.0.0+build.7", "12.0.0+build.2", false},
		{"12.0.0", "dev", false},
		{"12.0.0", "", false},
		{"1.0.0", "1.0", false},
	}

	for _, tt := range tests {
		t.Run(tt.a+"_vs_"+tt.b, func(t *testing.T) {
			assert.Equal(t, tt.want, semverGreater(tt.a, tt.b))
		})
	}
}

func TestAssetSHA256Digest(t *testing.T) {
	const sum = "01e4bb2ba530b9269b6391569a7865e3e90bcecc1256ec632dc31c01551b5773"
	assert.Equal(t, sum, assetSHA256Digest("sha256:"+sum))
	assert.Equal(t, sum, assetSHA256Digest("SHA256:"+strings.ToUpper(sum)))

	for _, invalid := range []string{
		"",
		"sha512:" + sum,
		"sha256:short",
		"sha256:" + strings.Repeat("z", 64),
	} {
		assert.Empty(t, assetSHA256Digest(invalid), invalid)
	}
}

func TestInAppUpdateSupportRequiresExternalRecoveryOwner(t *testing.T) {
	assert.True(t, inAppUpdateSupported("linux"))
	assert.True(t, inAppUpdateSupported("darwin"), "macOS uses the separately signed external rollback helper")
	assert.False(t, inAppUpdateSupported("windows"))
}

func TestReleaseAssetVersionBindsCanonicalTag(t *testing.T) {
	asset := findUpdateAssetName("11.17.0", runtime.GOOS, runtime.GOARCH)
	rawURL := "https://github.com/l33tdawg/sage/releases/download/v11.17.0/" + asset
	version, err := releaseAssetVersion(rawURL)
	require.NoError(t, err)
	require.Equal(t, "v11.17.0", version)
	require.True(t, releaseAssetMatchesPlatform(rawURL, version))
	require.False(t, releaseAssetMatchesPlatform(
		"https://github.com/l33tdawg/sage/releases/download/v11.17.0/wrong-platform.zip", version,
	))

	for _, rawURL := range []string{
		"https://github.com/l33tdawg/sage/releases/latest/download/SAGE.dmg",
		"https://github.com/l33tdawg/sage/releases/download/v11.17/SAGE.dmg",
		"https://github.com/l33tdawg/sage/releases/download/v11.17.0/extra/SAGE.dmg",
		"https://github.com/l33tdawg/sage/releases/download/v11.17.0%2Fbad/SAGE.dmg",
		"https://github.com.evil.invalid/l33tdawg/sage/releases/download/v11.17.0/SAGE.dmg",
		"https://github.com:8443/l33tdawg/sage/releases/download/v11.17.0/SAGE.dmg",
		"https://github.com/l33tdawg/other/releases/download/v11.17.0/SAGE.dmg",
	} {
		_, err := releaseAssetVersion(rawURL)
		require.Error(t, err, rawURL)
	}
}

func TestHandleRestartQueuesCoordinatedLifecycle(t *testing.T) {
	var calls atomic.Int32
	execPath := filepath.Join(t.TempDir(), "sage-gui")
	if runtime.GOOS != "windows" {
		require.NoError(t, os.WriteFile(execPath, []byte("#!/bin/sh\necho sage-gui 11.16.4\n"), 0o755))
	}
	h := &DashboardHandler{
		BootID: "boot-a", Version: "11.16.4", ExecPath: execPath,
		RequestRestart: func() error { return nil },
		PrepareRestartDrain: func(context.Context) (func(), func(), error) {
			return func() {}, func() {}, nil
		},
		RequestRestartPrepared: func(_ func(), commit func(), _ func()) error {
			commit()
			calls.Add(1)
			return nil
		},
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
	markUnencryptedLoopbackCEREBRUM(req)
	w := httptest.NewRecorder()
	h.handleRestart(w, req)
	if runtime.GOOS == "windows" {
		require.Equal(t, http.StatusOK, w.Code)
		require.Zero(t, calls.Load())
		return
	}
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, int32(1), calls.Load())
	assert.Contains(t, w.Body.String(), `"status":"draining"`)
	assert.Contains(t, w.Body.String(), `"boot_id":"boot-a"`)
	assert.NotContains(t, w.Body.String(), `"update_version"`)
}

func TestHandleRestartNewVersionRequiresVerifiedSnapshot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("in-process restart is unsupported on Windows")
	}
	makeVersionBinary := func(t *testing.T, version string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "sage-gui")
		require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\necho sage-gui "+version+" '(max-app-v27)'\n"), 0o755))
		return path
	}

	t.Run("failure leaves process running", func(t *testing.T) {
		var restartCalls atomic.Int32
		var snapshotCalls atomic.Int32
		execPath := makeVersionBinary(t, "11.17.0")
		before, err := os.ReadFile(execPath)
		require.NoError(t, err)
		h := &DashboardHandler{
			Version:  "11.16.4",
			ExecPath: execPath,
			PrepareRestartDrain: func(context.Context) (func(), func(), error) {
				return func() {}, func() {}, nil
			},
			RequestRestartPrepared: func(func(), func(), func()) error { return nil },
			PrepareVersionTransition: func(_ context.Context, target string, replacementMax uint64) (func(), error) {
				snapshotCalls.Add(1)
				require.Equal(t, "11.17.0", target)
				require.Equal(t, uint64(27), replacementMax)
				return nil, errors.New("verification failed")
			},
			RequestRestart: func() error {
				restartCalls.Add(1)
				return nil
			},
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
		markUnencryptedLoopbackCEREBRUM(req)
		w := httptest.NewRecorder()
		h.handleRestart(w, req)
		require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
		require.Equal(t, int32(1), snapshotCalls.Load())
		require.Zero(t, restartCalls.Load())
		after, err := os.ReadFile(execPath)
		require.NoError(t, err)
		require.Equal(t, before, after)
	})

	t.Run("success preserves exact target provenance", func(t *testing.T) {
		var restartCalls atomic.Int32
		var releaseCalls atomic.Int32
		var transferred func()
		var target string
		h := &DashboardHandler{
			Version:        "11.16.4",
			ExecPath:       makeVersionBinary(t, "v11.17.0"),
			RequestRestart: func() error { return nil },
			PrepareRestartDrain: func(context.Context) (func(), func(), error) {
				return func() {}, func() {}, nil
			},
			PrepareVersionTransition: func(_ context.Context, requested string, replacementMax uint64) (func(), error) {
				target = requested
				require.Equal(t, uint64(27), replacementMax)
				return func() { releaseCalls.Add(1) }, nil
			},
			RequestRestartPrepared: func(release, commit, _ func()) error {
				restartCalls.Add(1)
				commit()
				transferred = release
				return nil
			},
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
		markUnencryptedLoopbackCEREBRUM(req)
		w := httptest.NewRecorder()
		h.handleRestart(w, req)
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		require.Equal(t, "v11.17.0", target)
		require.Contains(t, w.Body.String(), `"update_version":"v11.17.0"`)
		require.Equal(t, int32(1), restartCalls.Load())
		require.Zero(t, releaseCalls.Load(), "handler must transfer, not release, the restart fence")
		require.NotNil(t, transferred)
		transferred()
		require.Equal(t, int32(1), releaseCalls.Load())
	})
}

func TestHandleRestartRecoveryFollowsDrainDecision(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("in-process restart is unsupported on Windows")
	}
	execPath := filepath.Join(t.TempDir(), "sage-gui")
	require.NoError(t, os.WriteFile(execPath, []byte("#!/bin/sh\necho sage-gui 12.0.0 '(max-app-v30)'\n"), 0o755))
	for _, tc := range []struct {
		name        string
		reject      bool
		abortOnSend bool
		veto        bool
	}{
		{name: "committed after queue acceptance"},
		{name: "signing veto after queue acceptance", veto: true},
		{name: "queue full", reject: true},
		{name: "binary preservation already aborted", reject: true, abortOnSend: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var events []string
			record := func(event string) func() { return func() { events = append(events, event) } }
			var release, commit, abort func()
			h := &DashboardHandler{
				Version: "12.0.0-beta.4", ExecPath: execPath,
				RequestRestart: func() error { return nil },
				PrepareRestartDrain: func(context.Context) (func(), func(), error) {
					return record("commit drain"), record("abort drain"), nil
				},
				PrepareVersionTransition: func(context.Context, string, uint64) (func(), error) {
					return record("release"), nil
				},
				RequestRestartPrepared: func(unlock, accept, cancel func()) error {
					if tc.abortOnSend {
						cancel()
					}
					if tc.reject {
						return errors.New("restart rejected")
					}
					release, commit, abort = unlock, accept, cancel
					return nil
				},
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
			markUnencryptedLoopbackCEREBRUM(req)
			w := httptest.NewRecorder()
			h.handleRestartWithRecovery(w, req, func(path string) (func(), func(), error) {
				require.Equal(t, execPath, path)
				return record("commit helper"), record("abort helper"), nil
			})
			aborted := []string{"abort helper", "abort drain", "release"}
			if tc.reject {
				require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
				require.Equal(t, aborted, events)
				return
			}
			require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
			require.Empty(t, events, "queued restarts can still be vetoed")
			if tc.veto {
				abort()
				release()
				require.Equal(t, aborted, events)
				return
			}
			commit()
			commit() // shutdown re-adopts the prepared request
			abort()  // final deferred cleanup must not kill the helper
			require.Equal(t, []string{"commit drain", "commit helper"}, events)
			release()
			require.Equal(t, []string{"commit drain", "commit helper", "release"}, events)
		})
	}
}

func TestHandleRestartFailsClosedWhenDiskVersionIsUnknown(t *testing.T) {
	var restartCalls atomic.Int32
	path := filepath.Join(t.TempDir(), "sage-gui")
	require.NoError(t, os.WriteFile(path, []byte("not executable"), 0o600))
	h := &DashboardHandler{
		Version: "11.16.4", ExecPath: path,
		RequestRestart: func() error { restartCalls.Add(1); return nil },
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
	markUnencryptedLoopbackCEREBRUM(req)
	w := httptest.NewRecorder()
	h.handleRestart(w, req)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	require.Zero(t, restartCalls.Load())
}

func TestHandleRestartPreparedEnqueueFailureAbortsWithoutCommit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("in-process restart is unsupported on Windows")
	}
	execPath := filepath.Join(t.TempDir(), "sage-gui")
	require.NoError(t, os.WriteFile(execPath, []byte("#!/bin/sh\necho sage-gui 11.16.4\n"), 0o755))
	var commits, aborts atomic.Int32
	h := &DashboardHandler{
		Version: "11.16.4", ExecPath: execPath, RequestRestart: func() error { return nil },
		PrepareRestartDrain: func(ctx context.Context) (func(), func(), error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok, "restart preparation must have an explicit deadline")
			require.LessOrEqual(t, time.Until(deadline), 15*time.Second)
			return func() { commits.Add(1) }, func() { aborts.Add(1) }, nil
		},
		RequestRestartPrepared: func(func(), func(), func()) error { return errors.New("queue full") },
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
	markUnencryptedLoopbackCEREBRUM(req)
	w := httptest.NewRecorder()
	h.handleRestart(w, req)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	require.Zero(t, commits.Load())
	require.Equal(t, int32(1), aborts.Load())
}

func TestHandleRestartRejectsAgentAndUpdateRace(t *testing.T) {
	h := &DashboardHandler{RequestRestart: func() error { return nil }}
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
	signAgentRequest(t, req, priv, nil)
	w := httptest.NewRecorder()
	h.handleRestart(w, req.WithContext(context.WithValue(req.Context(), verifiedDashboardAgentKey{}, hex.EncodeToString(priv.Public().(ed25519.PublicKey)))))
	require.Equal(t, http.StatusForbidden, w.Code)

	h.UpdateInProgress.Store(true)
	req = httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/restart", nil)
	markLocalCEREBRUM(h, req)
	w = httptest.NewRecorder()
	h.handleRestart(w, req)
	require.Equal(t, http.StatusConflict, w.Code)
}

func TestHandleApplyUpdateRequiresTrustedChecksum(t *testing.T) {
	h := &DashboardHandler{}
	body := strings.NewReader(`{"download_url":"https://github.com/l33tdawg/sage/releases/download/v11.7.0/sage.tar.gz"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/apply", body)
	markUnencryptedLoopbackCEREBRUM(req)
	w := httptest.NewRecorder()
	h.handleApplyUpdate(w, req)
	require.Equal(t, http.StatusBadRequest, w.Code)
	switch runtime.GOOS {
	case "windows":
		assert.Contains(t, w.Body.String(), "signed release installer")
	default:
		assert.Contains(t, w.Body.String(), "checksum")
	}
}

func TestUnsupportedPlatformApplyRejectsBeforeAnyUpdaterMutation(t *testing.T) {
	if inAppUpdateSupported(runtime.GOOS) {
		t.Skip("this platform intentionally supports the in-app updater")
	}
	vaultDir := t.TempDir()
	vaultPath := filepath.Join(vaultDir, "vault.key")
	require.NoError(t, os.WriteFile(vaultPath, []byte("irreplaceable-vault"), 0600))
	h := &DashboardHandler{VaultKeyPath: vaultPath}
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/apply", strings.NewReader(`{`))
	markUnencryptedLoopbackCEREBRUM(req)
	w := httptest.NewRecorder()

	h.handleApplyUpdate(w, req)

	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	assert.False(t, h.UpdateInProgress.Load(), "manual-install rejection must not claim the updater lock")
	h.updateStateMu.RLock()
	stateLen := len(h.updateState)
	h.updateStateMu.RUnlock()
	assert.Zero(t, stateLen, "manual-install rejection must not publish a queued updater state")
	require.NoFileExists(t, filepath.Join(vaultDir, "backups", "vault-pre-update.key"))
	require.NoFileExists(t, vaultPath+".update-pending")
	data, err := os.ReadFile(vaultPath)
	require.NoError(t, err)
	assert.Equal(t, "irreplaceable-vault", string(data))
}

func TestUnencryptedLoopbackCEREBRUMReachesUpdaterThroughRouter(t *testing.T) {
	h, _ := newTestHandler(t)
	router := testRouter(h)
	body := strings.NewReader(`{"download_url":"https://github.com/l33tdawg/sage/releases/download/v11.14.2/sage.tar.gz"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/apply", body)
	req.Header.Set("Content-Type", "application/json")
	markUnencryptedLoopbackCEREBRUM(req)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	switch runtime.GOOS {
	case "windows":
		assert.Contains(t, w.Body.String(), "signed release installer")
	default:
		assert.Contains(t, w.Body.String(), "checksum")
	}
}

func markUnencryptedLoopbackCEREBRUM(req *http.Request) {
	req.Header.Set("Origin", "http://localhost:8080")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Host = "localhost:8080"
	req.RemoteAddr = "127.0.0.1:54321"
}

func TestUpdateStatusSurvivesDroppedSSEConnection(t *testing.T) {
	h := &DashboardHandler{}
	h.UpdateInProgress.Store(true)
	h.sendUpdateProgress("verify", "active", "Verifying SHA-256 checksum...")

	w := httptest.NewRecorder()
	h.handleGetUpdateStatus(w, httptest.NewRequest(http.MethodGet, "/v1/dashboard/settings/update/status", nil))
	require.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `{
		"in_progress": true,
		"state": {
			"step": "verify",
			"status": "active",
			"message": "Verifying SHA-256 checksum..."
		}
	}`, w.Body.String())
}

func TestLinuxPackagedBinarySwapEndToEnd(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the release workflow supplies a Linux GoReleaser archive on its native runner")
	}
	archivePath := strings.TrimSpace(os.Getenv("SAGE_PACKAGED_UPDATE_ARCHIVE"))
	expectedVersion := strings.TrimSpace(os.Getenv("SAGE_PACKAGED_UPDATE_VERSION"))
	if archivePath == "" || expectedVersion == "" {
		t.Skip("set SAGE_PACKAGED_UPDATE_ARCHIVE and SAGE_PACKAGED_UPDATE_VERSION in the release artifact job")
	}
	archiveInfo, err := os.Lstat(archivePath)
	require.NoError(t, err)
	require.True(t, archiveInfo.Mode().IsRegular())
	require.Zero(t, archiveInfo.Mode()&os.ModeSymlink)

	archive, err := os.Open(archivePath) //nolint:gosec // Release job supplied the exact artifact path.
	require.NoError(t, err)
	extractedPath, err := extractBinaryFromTarGz(archive, "sage-gui")
	require.NoError(t, err)
	require.NoError(t, archive.Close())
	t.Cleanup(func() { _ = os.Remove(extractedPath) })
	require.True(t, appupdate.SameReleaseVersion(appupdate.DiskBinaryVersion(context.Background(), extractedPath), expectedVersion))

	dir := t.TempDir()
	execPath := filepath.Join(dir, "sage-gui")
	require.NoError(t, os.WriteFile(execPath, []byte("#!/bin/sh\nprintf 'sage-gui 0.0.0\\n'\n"), 0755))
	require.NoError(t, appupdate.InstallPendingBinary(execPath, extractedPath, expectedVersion))
	require.True(t, appupdate.SameReleaseVersion(appupdate.DiskBinaryVersion(context.Background(), execPath), expectedVersion))
	marker, err := os.ReadFile(execPath + ".update-pending")
	require.NoError(t, err)
	var record map[string]string
	require.NoError(t, json.Unmarshal(marker, &record))
	require.Equal(t, map[string]string{"version": expectedVersion, "rollback_version": "0.0.0"}, record)
	require.NoError(t, ConfirmPendingUpdate(execPath))
	require.NoFileExists(t, execPath+".update-pending")
	require.Equal(t, "0.0.0", appupdate.DiskBinaryVersion(context.Background(), execPath+".old"))
}

func TestFindAssetName(t *testing.T) {
	assert.Equal(t, "SAGE-v3.7.0-macOS-arm64.dmg", findUpdateAssetName("3.7.0", "darwin", "arm64"))
	assert.Equal(t, "SAGE-v3.7.0-macOS-x86_64.dmg", findUpdateAssetName("3.7.0", "darwin", "amd64"))
	assert.Equal(t, "sage-gui_3.7.0_linux_amd64.tar.gz", findUpdateAssetName("3.7.0", "linux", "amd64"))
	assert.Equal(t, "sage-gui_3.7.0_windows_arm64.zip", findUpdateAssetName("3.7.0", "windows", "arm64"))
}

func TestRedirectRestriction(t *testing.T) {
	// Set up a malicious server that the redirect would point to
	malicious := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("malicious payload")) //nolint:errcheck
	}))
	defer malicious.Close()

	// Set up a server that redirects to the malicious server
	redirector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, malicious.URL+"/evil", http.StatusFound)
	}))
	defer redirector.Close()

	// Build the CheckRedirect function (same as in handleApplyUpdate)
	checkRedirect := func(req *http.Request, via []*http.Request) error {
		u := req.URL.String()
		allowed := strings.HasPrefix(u, "https://github.com/") ||
			strings.HasPrefix(u, "https://objects.githubusercontent.com/") ||
			strings.HasPrefix(u, "https://release-assets.githubusercontent.com/")
		if !allowed {
			return fmt.Errorf("redirect to non-GitHub URL blocked")
		}
		return nil
	}

	// Test: non-GitHub redirect is blocked
	t.Run("blocks non-GitHub redirect", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "https://evil.com/payload", nil)
		err := checkRedirect(req, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "redirect to non-GitHub URL blocked")
	})

	// Test: GitHub redirect is allowed
	t.Run("allows GitHub redirect", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "https://github.com/l33tdawg/sage/releases/download/v3.7.0/archive.tar.gz", nil)
		err := checkRedirect(req, nil)
		assert.NoError(t, err)
	})

	// Test: objects.githubusercontent.com redirect is allowed
	t.Run("allows githubusercontent redirect", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "https://objects.githubusercontent.com/some-hash/archive.tar.gz", nil)
		err := checkRedirect(req, nil)
		assert.NoError(t, err)
	})

	// Test: release-assets.githubusercontent.com redirect is allowed
	t.Run("allows release-assets githubusercontent redirect", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "https://release-assets.githubusercontent.com/github-production-release-asset/123456/archive.tar.gz", nil)
		err := checkRedirect(req, nil)
		assert.NoError(t, err)
	})
}

func TestPathTraversalRejection(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want bool // true = should be rejected
	}{
		{"clean URL", "https://github.com/l33tdawg/sage/releases/download/v3.7.0/archive.tar.gz", false},
		{"path traversal", "https://github.com/l33tdawg/sage/releases/download/../../evil.tar.gz", true},
		{"double dot in query", "https://github.com/l33tdawg/sage/releases/download/v3.7.0/a..b.tar.gz", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rejected := strings.Contains(tt.url, "..")
			assert.Equal(t, tt.want, rejected)
		})
	}
}

func TestInstallErrorMessagePermissionDenied(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("read-only dir permission semantics differ on Windows")
	}

	// Simulate the TCC failure mode: renaming a binary inside a directory we
	// cannot write to (like /Applications/SAGE.app/Contents/MacOS when macOS
	// denies App Management).
	locked := filepath.Join(t.TempDir(), "locked")
	require.NoError(t, os.Mkdir(locked, 0755))
	binPath := filepath.Join(locked, "sage-gui")
	require.NoError(t, os.WriteFile(binPath, []byte("old binary"), 0755))
	require.NoError(t, os.Chmod(locked, 0555))
	t.Cleanup(func() { _ = os.Chmod(locked, 0755) })

	err := os.Rename(binPath, binPath+".old")
	require.Error(t, err, "rename inside a read-only dir should fail")
	assert.True(t, isPermissionDenied(err), "rename failure should be detected as permission denied: %v", err)

	downloadURL := "https://github.com/l33tdawg/sage/releases/download/v10.5.0/sage-gui_10.5.0_darwin_arm64.tar.gz"
	msg := installErrorMessage("Failed to backup current binary", err, downloadURL)

	if runtime.GOOS == "darwin" {
		// Actionable guidance, not a dead end
		assert.Contains(t, msg, "App Management")
		assert.Contains(t, msg, "System Settings")
		assert.Contains(t, msg, "quit SAGE")
		assert.Contains(t, msg, "https://github.com/l33tdawg/sage/releases/tag/v10.5.0")
	} else {
		assert.Contains(t, msg, "Failed to backup current binary")
	}
}

func TestInstallErrorMessageGenericError(t *testing.T) {
	// Non-permission errors keep the plain "action: error" shape.
	err := errors.New("no space left on device")
	msg := installErrorMessage("Failed to install", err, "https://github.com/l33tdawg/sage/releases/download/v10.5.0/x.tar.gz")
	assert.Equal(t, "Failed to install: no space left on device", msg)
	assert.NotContains(t, msg, "App Management")
}

func TestIsPermissionDenied(t *testing.T) {
	assert.True(t, isPermissionDenied(os.ErrPermission))
	assert.True(t, isPermissionDenied(fmt.Errorf("rename failed: %w", os.ErrPermission)))
	assert.False(t, isPermissionDenied(errors.New("operation not permitted"))) // plain string, no errno
	assert.False(t, isPermissionDenied(errors.New("disk full")))
	assert.False(t, isPermissionDenied(nil))
}

func TestReleasePageURL(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{
			"asset URL",
			"https://github.com/l33tdawg/sage/releases/download/v10.5.0/sage-gui_10.5.0_darwin_arm64.tar.gz",
			"https://github.com/l33tdawg/sage/releases/tag/v10.5.0",
		},
		{
			"no marker falls back to latest",
			"https://github.com/l33tdawg/sage/archive/main.tar.gz",
			"https://github.com/l33tdawg/sage/releases/latest",
		},
		{
			"marker without asset falls back to latest",
			"https://github.com/l33tdawg/sage/releases/download/v10.5.0",
			"https://github.com/l33tdawg/sage/releases/latest",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, releasePageURL(tt.url))
		})
	}
}

func TestRestartRequired(t *testing.T) {
	tests := []struct {
		name          string
		running, disk string
		want          bool
	}{
		{"disk newer than running", "v10.4.4", "v10.5.0", true},
		{"same version", "v10.4.4", "v10.4.4", false},
		{"same modulo v prefix", "10.4.4", "v10.4.4", false},
		{"disk unknown", "v10.4.4", "", false},
		{"running unknown", "", "v10.5.0", false},
		{"running dev", "dev", "v10.5.0", false},
		{"disk dev", "v10.4.4", "dev", false},
		{"disk older still differs", "v10.5.0", "v10.4.4", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, restartRequired(tt.running, tt.disk))
		})
	}
}

func TestTrustedGitHubReleaseURLAndDowngradeRejection(t *testing.T) {
	assert.Equal(t,
		"https://github.com/l33tdawg/sage/releases/tag/v12.0.0",
		trustedGitHubReleaseURL("https://github.com/l33tdawg/sage/releases/tag/v12.0.0"),
	)
	assert.Empty(t, trustedGitHubReleaseURL("javascript:alert(1)"))
	assert.Empty(t, trustedGitHubReleaseURL("https://evil.example/l33tdawg/sage/releases/tag/v12.0.0"))
	assert.Empty(t, trustedGitHubReleaseURL("https://github.com/other/repo/releases/tag/v12.0.0"))
	assert.Empty(t, trustedGitHubReleaseURL("https://github.com/l33tdawg/sage/releases/../../../evil/repo"))
	assert.Empty(t, trustedGitHubReleaseURL("https://github.com:8443/l33tdawg/sage/releases/tag/v12.0.0"))
	assert.Empty(t, trustedGitHubReleaseURL("https://github.com/l33tdawg/sage/releases/tag/v12.0.0?next=evil"))
	assert.Equal(t, "short", shortNodeID("short"))
	assert.Equal(t, "123456789012", shortNodeID("1234567890123456"))

	if inAppUpdateSupported(runtime.GOOS) {
		h := &DashboardHandler{Version: "v12.0.0"}
		asset := findUpdateAssetName("11.9.0", runtime.GOOS, runtime.GOARCH)
		if asset != "" {
			checksum := strings.Repeat("a", 64)
			payload := fmt.Sprintf(
				`{"download_url":"https://github.com/l33tdawg/sage/releases/download/v11.9.0/%s","checksum":"%s"}`,
				asset, checksum,
			)
			req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/settings/update/apply", strings.NewReader(payload))
			markUnencryptedLoopbackCEREBRUM(req)
			w := httptest.NewRecorder()
			h.handleApplyUpdate(w, req)
			require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "not newer")
		}
	}

	h, _ := newTestHandler(t)
	h.Encrypted.Store(true)
	router := testRouter(h)
	for _, ep := range []string{"/v1/mcp-config", "/v1/dashboard/chain/validators"} {
		req := httptest.NewRequest(http.MethodGet, ep, nil)
		req.RemoteAddr = "127.0.0.1:54321"
		req.Host = "localhost:8080"
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, http.StatusUnauthorized, w.Code, "%s: %s", ep, w.Body.String())
	}

	// Unencrypted /v1/dashboard/health must still refuse detailed disclosure to
	// DNS-rebinding browser tabs and remote LAN callers.
	h.Encrypted.Store(false)
	dnsRebindReq := httptest.NewRequest(http.MethodGet, "/v1/dashboard/health", nil)
	dnsRebindReq.RemoteAddr = "127.0.0.1:54321"
	dnsRebindReq.Host = "attacker.example:8080"
	dnsRebindReq.Header.Set("Sec-Fetch-Site", "same-origin")
	assert.False(t, h.shouldRevealHealthDetail(dnsRebindReq))

	lanReq := httptest.NewRequest(http.MethodGet, "/v1/dashboard/health", nil)
	lanReq.RemoteAddr = "192.168.1.50:54321"
	lanReq.Host = "192.168.1.10:8080"
	assert.False(t, h.shouldRevealHealthDetail(lanReq))

	cliReq := httptest.NewRequest(http.MethodGet, "/v1/dashboard/health", nil)
	cliReq.RemoteAddr = "127.0.0.1:54321"
	cliReq.Host = "localhost:8080"
	assert.True(t, h.shouldRevealHealthDetail(cliReq))

	// L4: Concurrent login rate-limit checks must be race-free and cap at 5/min.
	var wg sync.WaitGroup
	var allowed atomic.Int32
	base := time.Now()
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if h.allowLoginAttempt("127.0.0.1", base) {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, int32(5), allowed.Load())
}
