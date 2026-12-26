package web

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/pairing"
)

// TestRedeemRateLimiter_ConcurrentAllowSweep exercises allow() and sweep()
// concurrently. With the limiter's internal mutex this must be race-free under
// `go test -race` (the reaper calls sweep() while guest handlers call allow()).
func TestRedeemRateLimiter_ConcurrentAllowSweep(t *testing.T) {
	rl := &redeemRateLimiter{}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			ips := []string{"10.0.0.1", "10.0.0.2", "192.168.1.5"}
			for i := 0; i < 500; i++ {
				rl.allow(ips[i%len(ips)])
				if i%50 == 0 {
					rl.sweep()
				}
			}
		}(g)
	}
	wg.Wait()
}

// TestRedeemRateLimiter_Caps confirms the 10/window cap still holds.
func TestRedeemRateLimiter_Caps(t *testing.T) {
	rl := &redeemRateLimiter{}
	allowed := 0
	for i := 0; i < 20; i++ {
		if rl.allow("1.2.3.4") {
			allowed++
		}
	}
	if allowed != redeemMaxAttempts {
		t.Fatalf("allowed %d, want %d", allowed, redeemMaxAttempts)
	}
	// A different IP has its own budget.
	if !rl.allow("5.6.7.8") {
		t.Fatal("second IP should be allowed independently")
	}
}

func TestRedeemRateLimiter_ReclaimsExpiredBucketsAtBound(t *testing.T) {
	rl := &redeemRateLimiter{attempts: make(map[string][]time.Time, redeemMaxTrackedIPs)}
	expired := time.Now().Add(-redeemWindow - time.Second)
	for i := 0; i < redeemMaxTrackedIPs; i++ {
		rl.attempts[fmt.Sprintf("198.51.100.%d", i)] = []time.Time{expired}
	}

	require.True(t, rl.allow("203.0.113.1"))
	require.Len(t, rl.attempts, 1)
	require.Contains(t, rl.attempts, "203.0.113.1")
}

func TestRedeemRateLimiter_CapsLiveDistinctIPBuckets(t *testing.T) {
	rl := &redeemRateLimiter{}
	for i := 0; i < redeemMaxTrackedIPs; i++ {
		require.True(t, rl.allow(fmt.Sprintf("2001:db8::%x", i)))
	}

	require.False(t, rl.allow("2001:db8::ffff:ffff"))
	require.Len(t, rl.attempts, redeemMaxTrackedIPs)
}

const (
	scopedHostStart = `{"lan_ip":"127.0.0.1","scoped":true}`
	legacyHostStart = `{"lan_ip":"127.0.0.1"}`
)

type joinHostFixture struct {
	h       *DashboardHandler
	host    http.Handler
	guest   http.Handler
	stopped chan struct{}
}

// Exercise the dashboard and the temporary guest routes without opening a
// socket. Each listener has a separate signal so stale cleanup is observable.
func newJoinHostFixture() *joinHostFixture {
	h := &DashboardHandler{
		QuorumEnabled:     true,
		NetworkJoin:       NewNetworkJoinStore(),
		BuildJoinBundleFn: func(string) ([]byte, error) { return []byte("fixture bundle"), nil },
	}
	r := chi.NewRouter()
	r.Use(h.authMiddleware, h.cerebrumBrowserLocalityGate, h.dashboardOperatorMutationGate, h.wizardSecurityGate)
	h.RegisterNetworkJoinHostRoutes(r)
	f := &joinHostFixture{h: h, host: r}
	h.PairingListenerFn = func(guest http.Handler) (func(), int, error) {
		stopped := make(chan struct{})
		f.guest, f.stopped = guest, stopped
		return func() { close(stopped) }, 12345, nil
	}
	return f
}

func (f *joinHostFixture) request(action, body string) *httptest.ResponseRecorder {
	method := http.MethodPost
	if strings.HasPrefix(action, "status") {
		method = http.MethodGet
	}
	rec := httptest.NewRecorder()
	if strings.HasPrefix(action, "/pair/") {
		f.guest.ServeHTTP(rec, httptest.NewRequest(method, action, strings.NewReader(body)))
		return rec
	}
	req := httptest.NewRequest(method, "/v1/dashboard/network/join/host/"+action, strings.NewReader(body))
	markLocalCEREBRUM(f.h, req)
	f.host.ServeHTTP(rec, req)
	return rec
}

type joinHostReply struct {
	ID                                   string `json:"session_id"`
	Guest                                string `json:"guest_node_id"`
	Token, State, SAS, Nonce, Ciphertext string
}

func (f *joinHostFixture) ok(t *testing.T, action, body string) joinHostReply {
	t.Helper()
	rec := f.request(action, body)
	require.Equal(t, http.StatusOK, rec.Code, action)
	var result joinHostReply
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	return result
}

func joinHostHello(id string, secret []byte, guest, nonce string) string {
	proof := pairing.ProofHello(secret, id, nonce, guest)
	return fmt.Sprintf(`{"session_id":%q,"guest_node_id":%q,"guest_nonce":%q,"proof":%q}`, id, guest, nonce, proof)
}

func TestJoinHostOnlyApprovesTheDisplayedGuest(t *testing.T) {
	f := newJoinHostFixture()
	s := f.ok(t, "start", scopedHostStart)
	require.NotEmpty(t, s.ID)
	id := fmt.Sprintf(`{"session_id":%q}`, s.ID)
	status := "status?session_id=" + s.ID
	token, secret, err := pairing.DecodeToken(s.Token)
	require.NoError(t, err)
	require.Equal(t, token.SessionID, s.ID)
	fetch := fmt.Sprintf(`{"session_id":%q,"proof":%q}`, s.ID, pairing.ProofBundle(secret, s.ID))
	approve := func(sid, guest, sas string) string {
		return fmt.Sprintf(`{"session_id":%q,"guest_node_id":%q,"sas":%q}`, sid, guest, sas)
	}
	original := joinHostHello(s.ID, secret, "guest-a", "nonce")
	sas := f.ok(t, "/pair/hello", original).SAS
	shown := f.ok(t, status, "")
	require.Equal(t, s.ID, shown.ID)
	require.Equal(t, "guest-a", shown.Guest)
	require.Equal(t, sas, shown.SAS)
	for _, action := range []string{"status", "status?session_id=stale"} {
		stale := f.request(action, "")
		require.Equal(t, http.StatusConflict, stale.Code)
		require.NotContains(t, stale.Body.String(), s.ID)
		require.NotContains(t, stale.Body.String(), sas)
	}

	// A second guest scanning the same code must not start polling for the
	// first guest's session-wide approval. An exact retry is harmless.
	require.Equal(t, sas, f.ok(t, "/pair/hello", original).SAS)
	for _, other := range []string{
		joinHostHello(s.ID, secret, "guest-b", "other"),
		joinHostHello(s.ID, secret, "guest-b", "nonce"),
		joinHostHello(s.ID, secret, "guest-a", "other"),
	} {
		denied := f.request("/pair/hello", other)
		require.Equal(t, http.StatusConflict, denied.Code)
		require.Contains(t, denied.Body.String(), "fresh pairing code")
	}
	require.Equal(t, shown, f.ok(t, status, ""))
	for _, body := range []string{"", "{}", id, approve("stale", "guest-a", sas),
		approve(s.ID, "guest-b", sas), approve(s.ID, "guest-a", "wrong")} {
		require.Equal(t, http.StatusConflict, f.request("approve", body).Code)
	}
	require.Equal(t, http.StatusAccepted, f.request("/pair/bundle", fetch).Code)
	approved := f.ok(t, "approve", approve(shown.ID, shown.Guest, shown.SAS))
	require.Equal(t, s.ID, approved.ID)
	require.Equal(t, "approved", approved.State)
	require.Equal(t, sas, f.ok(t, "/pair/hello", original).SAS)
	require.Equal(t, "approved", f.ok(t, status, "").State)

	// Dismissing another tab must not close the approval before the guest
	// fetches it, and a second start cannot silently replace this pairing.
	for _, body := range []string{"", "{}", `{"session_id":"stale"}`} {
		require.Equal(t, http.StatusConflict, f.request("abort", body).Code)
	}
	for _, body := range []string{legacyHostStart, scopedHostStart} {
		require.Equal(t, http.StatusConflict, f.request("start", body).Code)
	}
	for range 2 {
		reply := f.ok(t, "/pair/bundle", fetch)
		data, err := pairing.DecryptBundle(secret, reply.Nonce, reply.Ciphertext)
		require.NoError(t, err)
		require.Equal(t, "fixture bundle", string(data))
	}
	aborted := f.ok(t, "abort", id)
	require.Equal(t, s.ID, aborted.ID)
	require.Equal(t, "aborted", aborted.State)
	select {
	case <-f.stopped:
	default:
		t.Fatal("abort acknowledged before listener shutdown")
	}
	require.Equal(t, http.StatusNotFound, f.request("/pair/bundle", fetch).Code)
	require.Equal(t, s.ID, f.ok(t, "abort", id).ID)
}

func TestJoinHostExpiryAndLateAbortCannotCloseNewPairing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newJoinHostFixture()
		first := f.ok(t, "start", scopedHostStart)
		oldID := fmt.Sprintf(`{"session_id":%q}`, first.ID)
		time.Sleep(joinSessionTTL + time.Second)
		synctest.Wait()
		select {
		case <-f.stopped:
		default:
			t.Fatal("expired pairing still listening")
		}
		status := f.ok(t, "status?session_id="+first.ID, "")
		require.Equal(t, "none", status.State)
		require.Equal(t, first.ID, status.ID)
		require.Equal(t, http.StatusConflict, f.request("approve", oldID).Code)
		second := f.ok(t, "start", scopedHostStart)
		require.Equal(t, http.StatusConflict, f.request("abort", oldID).Code)
		require.Equal(t, "waiting", f.ok(t, "status?session_id="+second.ID, "").State)
		f.ok(t, "abort", fmt.Sprintf(`{"session_id":%q}`, second.ID))
	})
}

func TestJoinHostLegacyControlsWorkOnlyOnLegacyPairing(t *testing.T) {
	f := newJoinHostFixture()
	f.ok(t, "start", legacyHostStart)
	s := f.ok(t, "start", legacyHostStart)
	_, secret, err := pairing.DecodeToken(s.Token)
	require.NoError(t, err)
	f.ok(t, "/pair/hello", joinHostHello(s.ID, secret, "guest", "nonce"))
	f.ok(t, "/pair/hello", joinHostHello(s.ID, secret, "replacement", "new"))
	require.Equal(t, "replacement", f.ok(t, "status", "").Guest)
	require.Equal(t, s.ID, f.ok(t, "status", "").ID)
	require.Equal(t, http.StatusConflict, f.request("start", scopedHostStart).Code)
	require.Equal(t, http.StatusConflict, f.request("approve", `{"session_id":"stale"}`).Code)
	for _, action := range []string{"approve", "abort"} {
		for _, malformed := range []string{`null`, `{"session_id":null}`, `{"session_id":""}`, `{"session_id":" "}`, `{"sessionId":"stale"}`, `{} {}`} {
			require.Equal(t, http.StatusBadRequest, f.request(action, malformed).Code, action, malformed)
		}
	}
	require.Equal(t, "connected", f.ok(t, "status", "").State)
	require.Equal(t, s.ID, f.ok(t, "approve", "{}").ID)
	require.Equal(t, s.ID, f.ok(t, "abort", "").ID)
}

func TestJoinHostConcurrentStartsKeepOneOwner(t *testing.T) {
	f := newJoinHostFixture()
	responses := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() { responses <- f.request("start", scopedHostStart) }()
	}
	first, second := <-responses, <-responses
	if second.Code == http.StatusOK {
		first, second = second, first
	}
	require.Equal(t, http.StatusOK, first.Code)
	require.Equal(t, http.StatusConflict, second.Code)
	var owner joinHostReply
	require.NoError(t, json.Unmarshal(first.Body.Bytes(), &owner))
	require.Equal(t, "waiting", f.ok(t, "status?session_id="+owner.ID, "").State)
	f.ok(t, "abort", fmt.Sprintf(`{"session_id":%q}`, owner.ID))
}
