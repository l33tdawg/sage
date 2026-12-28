package web

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/embedding"
)

type rerankerTestManager struct {
	RerankdManager
	url         string
	stop        func() error
	start       func()
	unavailable bool
}

func (m *rerankerTestManager) URL() string { return m.url }
func (m *rerankerTestManager) Start(context.Context) (string, error) {
	if m.start != nil {
		m.start()
	}
	return m.url, nil
}
func (m *rerankerTestManager) Probe(context.Context) bool { return !m.unavailable }
func (m *rerankerTestManager) Stop() error                { return m.stop() }

func postReranker(router http.Handler, route, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/"+route, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	return rec
}

func TestRerankerStopFailureKeepsManagedState(t *testing.T) {
	manual := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rerank" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `[{"index":0,"score":1}]`)
	}))
	defer manual.Close()
	const managed = "http://127.0.0.1:8082"
	for _, tc := range []struct {
		name, path, body string
		handoff          bool
	}{
		{"guided stop", "reranker/setup/stop", "", false},
		{"manual disable empty URL", "settings/reranker", `{"enabled":false,"url":""}`, false},
		{"manual disable retaining URL", "settings/reranker", `{"enabled":false,"url":"` + managed + `"}`, false},
		{"switch to reachable manual server", "settings/reranker", `{"enabled":true,"url":"` + manual.URL + `","model":"manual"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, db := newTestHandler(t)
			calls := 0
			h.Rerankd = &rerankerTestManager{url: managed, stop: func() error {
				calls++
				if calls == 1 {
					return errors.New("process still running")
				}
				return nil
			}}
			router := testRouter(h)
			require.Equal(t, http.StatusOK, postReranker(router, "reranker/setup/start", "").Code)
			before, err := db.GetAllPreferences(t.Context())
			require.NoError(t, err)
			on, model, url := db.RerankerInfo()
			require.True(t, on)
			require.Equal(t, managed, url)

			failed := postReranker(router, tc.path, tc.body)
			require.Equal(t, http.StatusBadGateway, failed.Code, failed.Body.String())
			require.Contains(t, failed.Body.String(), "process still running")
			after, err := db.GetAllPreferences(t.Context())
			require.NoError(t, err)
			require.Equal(t, before, after)
			on, m, u := db.RerankerInfo()
			require.True(t, on)
			require.Equal(t, model, m)
			require.Equal(t, url, u)

			require.Equal(t, http.StatusOK, postReranker(router, tc.path, tc.body).Code)
			require.Equal(t, 2, calls)
			prefs, err := db.GetAllPreferences(t.Context())
			require.NoError(t, err)
			require.Equal(t, "0", prefs["reranker_managed"])
			on, m, u = db.RerankerInfo()
			if tc.handoff {
				require.True(t, on)
				require.Equal(t, "manual", m)
				require.Equal(t, manual.URL, u)
				require.Equal(t, "1", prefs["reranker_enabled"])
			} else {
				require.False(t, on)
				require.Equal(t, "0", prefs["reranker_enabled"])
			}
		})
	}
}

func TestRerankerSaveKeepsOwnershipOfEnabledManagedServer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/rerank" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"results":[{"index":0,"relevance_score":1}]}`)
	}))
	defer server.Close()
	h, db := newTestHandler(t)
	stopped := false
	h.Rerankd = &rerankerTestManager{url: server.URL, stop: func() error { stopped = true; return nil }}
	router := testRouter(h)
	require.Equal(t, http.StatusOK, postReranker(router, "reranker/setup/start", "").Code)
	for _, url := range []string{server.URL, server.URL + "/", strings.Replace(server.URL, "127.0.0.1", "localhost", 1)} {
		save := postReranker(router, "settings/reranker", `{"enabled":true,"url":"`+url+`"}`)
		require.Equal(t, http.StatusOK, save.Code, save.Body.String())
		require.False(t, stopped)
	}
	prefs, err := db.GetAllPreferences(t.Context())
	require.NoError(t, err)
	require.Equal(t, "1", prefs["reranker_managed"])
	require.Equal(t, embedding.RerankKindLlamaCpp, prefs["reranker_kind"])
	require.Equal(t, server.URL, prefs["reranker_url"])
	h.Rerankd.(*rerankerTestManager).unavailable = true
	blocked := postReranker(router, "settings/reranker", `{"enabled":true,"url":"`+server.URL+`"}`)
	require.Equal(t, http.StatusServiceUnavailable, blocked.Code, "the listener responds but its manager reports a draining process")

	require.Equal(t, http.StatusOK, postReranker(router, "settings/reranker", `{"enabled":false}`).Code)
	require.True(t, stopped)
}

func TestRerankerSaveDoesNotGuessOwnershipOnPreferenceReadFailure(t *testing.T) {
	h, db := newTestHandler(t)
	h.Rerankd = &rerankerTestManager{url: "http://127.0.0.1:8082", stop: func() error {
		t.Fatal("must not stop a process without confirming ownership")
		return nil
	}}
	router := testRouter(h)
	require.Equal(t, http.StatusOK, postReranker(router, "reranker/setup/start", "").Code)
	h.prefStore = &onboardingPreferences{err: errors.New("database is locked")}
	save := postReranker(router, "settings/reranker", `{"enabled":false}`)
	require.Equal(t, http.StatusServiceUnavailable, save.Code)
	on, _, _ := db.RerankerInfo()
	require.True(t, on)
}

func TestRerankerConcurrentChangeRejectedUntilStartFinishes(t *testing.T) {
	h, db := newTestHandler(t)
	started, release := make(chan struct{}), make(chan struct{})
	h.Rerankd = &rerankerTestManager{url: "http://127.0.0.1:8082", start: func() {
		close(started)
		<-release
	}, stop: func() error { return nil }}
	router := testRouter(h)
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- postReranker(router, "reranker/setup/start", "") }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("start never reached the manager")
	}
	stop := postReranker(router, "reranker/setup/stop", "")
	disable := postReranker(router, "settings/reranker", `{"enabled":false}`)
	close(release)
	require.Equal(t, http.StatusOK, (<-result).Code)
	require.Equal(t, http.StatusConflict, stop.Code)
	require.Equal(t, http.StatusConflict, disable.Code)
	prefs, err := db.GetAllPreferences(t.Context())
	require.NoError(t, err)
	require.Equal(t, "1", prefs["reranker_managed"])
	require.Equal(t, "1", prefs["reranker_enabled"])
}
