package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/pairing"
)

const (
	joinA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	joinB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

type guestJoinTransport func(*http.Request) (*http.Response, error)

func (f guestJoinTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type guestJoinFixture struct {
	h      *DashboardHandler
	router http.Handler
	token  string
	path   string
}

// Exercise the actual handlers and pairing codec without binding a port or
// touching a real profile. The pending file stands in for the startup trigger.
func newGuestJoinFixture(t *testing.T) *guestJoinFixture {
	t.Helper()
	secret := bytes.Repeat([]byte{1}, pairing.SecretLen)
	token, err := pairing.EncodeToken("127.0.0.1:12345", "test", secret)
	require.NoError(t, err)
	nonce, ciphertext, err := pairing.EncryptBundle(secret, []byte(`{"chain_id":"fixture"}`))
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "pending-join.json")
	h := &DashboardHandler{
		GuestJoin:     NewGuestJoinStore(),
		GuestNodeIDFn: func() (string, error) { return "guest", nil },
		ValidatePendingJoinFn: func(data []byte) error {
			if string(data) != `{"chain_id":"fixture"}` {
				return errors.New("unexpected approval")
			}
			return nil
		},
		WritePendingJoinFn: func(data []byte) error { return os.WriteFile(path, data, 0600) },
		RemovePendingJoinFn: func() error {
			if err := os.Remove(path); !os.IsNotExist(err) {
				return err
			}
			return nil
		},
	}
	h.GuestJoin.transport = guestJoinTransport(func(r *http.Request) (*http.Response, error) {
		var req map[string]string
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			return nil, err
		}
		var body string
		switch r.URL.Path {
		case "/pair/hello":
			body = fmt.Sprintf(`{"sas":%q}`, pairing.SAS(secret, "test", req["guest_nonce"]))
		case "/pair/bundle":
			body = fmt.Sprintf(`{"nonce":%q,"ciphertext":%q}`, nonce, ciphertext)
		default:
			return nil, fmt.Errorf("unexpected pairing request: %s", r.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	router := chi.NewRouter()
	router.Use(h.authMiddleware, h.cerebrumBrowserLocalityGate, h.dashboardOperatorMutationGate, h.wizardSecurityGate)
	h.RegisterNetworkJoinGuestRoutes(router)
	t.Cleanup(h.WaitBackground)
	return &guestJoinFixture{h, router, token, path}
}

func (f *guestJoinFixture) request(action, id string) *httptest.ResponseRecorder {
	method, body := http.MethodPost, map[string]string{}
	if id != "" {
		body["attempt_id"] = id
	}
	switch action {
	case "start":
		body["token"] = f.token
	case "status":
		method, action = http.MethodGet, "status?attempt_id="+id
	}
	var data []byte
	if method == http.MethodPost {
		data, _ = json.Marshal(body)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, "/v1/dashboard/network/join/guest/"+action, bytes.NewReader(data))
	markLocalCEREBRUM(f.h, req)
	f.router.ServeHTTP(rec, req)
	return rec
}

func TestGuestJoinBadAttemptCannotFallBackToLegacyStaging(t *testing.T) {
	f := newGuestJoinFixture(t)
	for _, field := range []string{`"attempt_id":null`, `"attempt_id":""`, `"attemptId":"` + joinA + `"`} {
		rec := httptest.NewRecorder()
		body := strings.NewReader(fmt.Sprintf(`{"token":%q,%s}`, f.token, field))
		req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/network/join/guest/start", body)
		markLocalCEREBRUM(f.h, req)
		f.router.ServeHTTP(rec, req)
		f.h.WaitBackground()
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.NoFileExists(t, f.path)
	}
}

func TestGuestJoinRequiresExplicitConfirmationBeforeManualRestart(t *testing.T) {
	f := newGuestJoinFixture(t)
	require.Equal(t, http.StatusOK, f.request("start", joinA).Code)
	f.h.WaitBackground()
	approval := f.request("status", joinA).Body.String()
	require.Contains(t, approval, `"state":"ready"`)
	require.Contains(t, approval, `"armed":false`)
	require.NoFileExists(t, f.path)
	for _, action := range []string{"status", "restart", "cancel"} {
		method := http.MethodPost
		if action == "status" {
			method = http.MethodGet
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/v1/dashboard/network/join/guest/"+action, strings.NewReader(`{"attempt_id":"`+joinA+`"}`))
		markLocalCEREBRUM(f.h, req)
		req.Header.Del("Cookie")
		f.router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
		require.NotContains(t, rec.Body.String(), joinA)
		require.NoFileExists(t, f.path)
	}
	manual := f.request("restart", joinA)
	require.Equal(t, http.StatusOK, manual.Code)
	require.Contains(t, manual.Body.String(), `"restart_required":true`)
	require.Contains(t, f.request("status", joinA).Body.String(), `"armed":true`)
	data, err := os.ReadFile(f.path)
	require.NoError(t, err)
	require.JSONEq(t, `{"chain_id":"fixture"}`, string(data))
	require.Equal(t, http.StatusConflict, f.request("cancel", joinB).Code)
	require.FileExists(t, f.path)
	remove := f.h.RemovePendingJoinFn
	f.h.RemovePendingJoinFn = func() error { return &os.PathError{Op: "remove", Path: f.path, Err: os.ErrPermission} }
	resp := f.request("cancel", joinA)
	require.Equal(t, http.StatusInternalServerError, resp.Code)
	require.Contains(t, resp.Body.String(), "Do not restart")
	require.NotContains(t, resp.Body.String(), f.path)
	require.FileExists(t, f.path)
	status := f.request("status", joinA).Body.String()
	require.Contains(t, status, `"cancel_failed":true`)
	require.Contains(t, status, `"state":"error"`)
	require.Equal(t, http.StatusConflict, f.request("restart", joinA).Code)
	require.Equal(t, http.StatusConflict, f.request("start", joinB).Code)
	f.h.RemovePendingJoinFn = remove
	require.JSONEq(t, `{"attempt_id":"`+joinA+`","state":"cancelled"}`, f.request("cancel", joinA).Body.String())
	require.NoFileExists(t, f.path)
}

func TestGuestJoinCancelWinsAgainstDelayedHelloAndBundle(t *testing.T) {
	for _, phase := range []string{"/pair/hello", "/pair/bundle"} {
		t.Run(phase, func(t *testing.T) {
			f := newGuestJoinFixture(t)
			transport := f.h.GuestJoin.transport
			var cancelled *httptest.ResponseRecorder
			f.h.GuestJoin.transport = guestJoinTransport(func(r *http.Request) (*http.Response, error) {
				resp, err := transport.RoundTrip(r)
				if r.URL.Path == phase {
					cancelled = f.request("cancel", joinA)
				}
				return resp, err
			})
			started := f.request("start", joinA)
			f.h.WaitBackground()
			require.NotNil(t, cancelled)
			require.Equal(t, http.StatusOK, cancelled.Code)
			if phase == "/pair/hello" {
				require.NotEqual(t, http.StatusOK, started.Code)
			}
			require.Contains(t, f.request("status", joinA).Body.String(), `"state":"none"`)
			require.NoFileExists(t, f.path)
		})
	}
}

func TestGuestJoinCancelWaitsForLegacyStageThenRemoves(t *testing.T) {
	f := newGuestJoinFixture(t)
	writing, resume := make(chan struct{}), make(chan struct{})
	write := f.h.WritePendingJoinFn
	f.h.WritePendingJoinFn = func(data []byte) error {
		close(writing)
		<-resume
		return write(data)
	}
	require.Equal(t, http.StatusOK, f.request("start", "").Code)
	select {
	case <-writing:
	case <-time.After(5 * time.Second):
		close(resume)
		t.Fatal("bundle never reached staging")
	}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- f.request("cancel", "") }()
	select {
	case <-done:
		close(resume)
		t.Fatal("cancellation returned while an approved bundle could still be written")
	case <-time.After(50 * time.Millisecond):
		close(resume)
	}
	require.Equal(t, http.StatusOK, (<-done).Code)
	f.h.WaitBackground()
	require.NoFileExists(t, f.path)
}

func TestGuestJoinAttemptCannotCancelOrRestartAnotherJoin(t *testing.T) {
	f := newGuestJoinFixture(t)
	require.Equal(t, http.StatusOK, f.request("cancel", joinA).Code)
	require.Equal(t, http.StatusConflict, f.request("start", joinA).Code)
	started := f.request("start", joinB)
	require.Equal(t, http.StatusOK, started.Code)
	require.Contains(t, started.Body.String(), joinB)
	f.h.WaitBackground()
	require.Equal(t, http.StatusConflict, f.request("status", joinA).Code)
	require.Equal(t, http.StatusOK, f.request("cancel", joinA).Code) // replay a lost response
	require.Equal(t, http.StatusConflict, f.request("cancel", "").Code)
	require.Equal(t, http.StatusBadRequest, f.request("cancel", "malformed").Code)
	require.Equal(t, http.StatusConflict, f.request("restart", joinA).Code)
	require.NoFileExists(t, f.path)
	require.Contains(t, f.request("status", joinB).Body.String(), `"state":"ready"`)
	if !restartInProcessSupported() {
		return
	}
	f.h.RequestRestart = func() error { return errors.New("busy") }
	require.Equal(t, http.StatusServiceUnavailable, f.request("restart", joinB).Code)
	require.NoFileExists(t, f.path)
	f.h.RequestRestart = func() error { return nil }
	restart := f.request("restart", joinB)
	require.Equal(t, http.StatusAccepted, restart.Code)
	require.Contains(t, restart.Body.String(), joinB)
	require.Equal(t, http.StatusConflict, f.request("restart", joinB).Code)
	require.Equal(t, http.StatusConflict, f.request("cancel", joinB).Code)
	require.FileExists(t, f.path)
}

func TestGuestJoinLegacyAttemptCanBeRecoveredAfterReload(t *testing.T) {
	f := newGuestJoinFixture(t)
	rec := httptest.NewRecorder()
	body := strings.NewReader(fmt.Sprintf(`{"token":%q}`, f.token))
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/network/join/guest/start", body)
	markLocalCEREBRUM(f.h, req)
	f.router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	f.h.WaitBackground()
	var current struct {
		AttemptID string `json:"attempt_id"`
	}
	require.NoError(t, json.Unmarshal(f.request("status", "").Body.Bytes(), &current))
	require.Regexp(t, "^[a-f0-9]{32}$", current.AttemptID)
	require.Contains(t, f.request("status", current.AttemptID).Body.String(), `"state":"ready"`)
	require.Equal(t, http.StatusConflict, f.request("cancel", joinB).Code)
	require.FileExists(t, f.path)
	cancel := httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/dashboard/network/join/guest/cancel", nil)
	markLocalCEREBRUM(f.h, req)
	f.router.ServeHTTP(cancel, req)
	require.Equal(t, http.StatusOK, cancel.Code)
	require.NoFileExists(t, f.path)
}

func TestGuestJoinApprovalExpiresUnarmed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newGuestJoinFixture(t)
		require.Equal(t, http.StatusOK, f.request("start", joinA).Code)
		f.h.WaitBackground()
		require.Contains(t, f.request("status", joinA).Body.String(), `"state":"ready"`)
		time.Sleep(5*time.Minute + time.Second)
		synctest.Wait()
		require.Nil(t, f.h.GuestJoin.active.bundle)
		require.Contains(t, f.request("status", joinA).Body.String(), "expired")
		require.Equal(t, http.StatusConflict, f.request("restart", joinA).Code)
		require.NoFileExists(t, f.path)
		require.Equal(t, http.StatusOK, f.request("cancel", joinA).Code)
	})
}

func TestGuestJoinCannotRestartAfterFailedValidationOrArm(t *testing.T) {
	for _, stage := range []string{"validation", "arm"} {
		t.Run(stage, func(t *testing.T) {
			f := newGuestJoinFixture(t)
			f.h.RequestRestart = func() error { t.Fatal("unexpected restart"); return nil }
			if stage == "validation" {
				f.h.ValidatePendingJoinFn = func([]byte) error { return errors.New("different host build") }
			} else {
				f.h.WritePendingJoinFn = func([]byte) error { return os.ErrPermission }
			}
			require.Equal(t, http.StatusOK, f.request("start", joinA).Code)
			f.h.WaitBackground()
			if stage == "validation" {
				require.Contains(t, f.request("status", joinA).Body.String(), "different host build")
				require.Equal(t, http.StatusConflict, f.request("restart", joinA).Code)
			} else {
				require.Equal(t, http.StatusServiceUnavailable, f.request("restart", joinA).Code)
			}
			require.NoFileExists(t, f.path)
			require.Equal(t, http.StatusOK, f.request("cancel", joinA).Code)
		})
	}
}

func TestGuestJoinVetoDisarmsScopedApproval(t *testing.T) {
	if !restartInProcessSupported() {
		t.Skip("manual restart only")
	}
	for _, phase := range []string{"inline", "deferred", "failed removal"} {
		t.Run(phase, func(t *testing.T) {
			f := newGuestJoinFixture(t)
			require.Equal(t, http.StatusOK, f.request("start", joinA).Code)
			f.h.WaitBackground()
			aborts := 0
			var veto func()
			f.h.RequestRestart = func() error { return errors.New("unexpected legacy restart") }
			f.h.PrepareRestartDrain = func(context.Context) (func(), func(), error) {
				return func() { t.Fatal("unexpected commit") }, func() { aborts++ }, nil
			}
			f.h.RequestRestartPrepared = func(release, commit, abort func()) error {
				require.Nil(t, release)
				require.FileExists(t, f.path)
				veto = abort
				if phase == "inline" {
					abort()
					return errors.New("cannot preserve executable")
				}
				return nil
			}
			resp := f.request("restart", joinA)
			remove := f.h.RemovePendingJoinFn
			if phase == "inline" {
				require.Equal(t, http.StatusServiceUnavailable, resp.Code)
			} else {
				require.Equal(t, http.StatusAccepted, resp.Code)
				require.FileExists(t, f.path)
				if phase == "failed removal" {
					f.h.RemovePendingJoinFn = func() error { return os.ErrPermission }
				}
				veto()
			}
			require.Equal(t, 1, aborts)
			status := f.request("status", joinA).Body.String()
			if phase == "failed removal" {
				require.FileExists(t, f.path)
				require.Contains(t, status, `"cancel_failed":true`)
				f.h.RemovePendingJoinFn = remove
			} else {
				require.NoFileExists(t, f.path)
				require.Contains(t, status, `"armed":false`)
				require.Contains(t, status, `"state":"ready"`)
			}
			require.Equal(t, http.StatusOK, f.request("cancel", joinA).Code)
			require.NoFileExists(t, f.path)
		})
	}
}

func TestGuestJoinStorePostDoesNotFollowRedirects(t *testing.T) {
	targetHits := 0
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits++
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/secret", http.StatusFound)
	}))
	defer redirector.Close()

	store := NewGuestJoinStore()
	status, err := store.post(context.Background(), redirector.URL+"/pair", []byte(`{}`), nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusFound, status)
	require.Zero(t, targetHits, "GuestJoinStore.post must not follow HTTP redirects")
}
