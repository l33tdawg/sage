//go:build (darwin && webkit) || explorerchromium

package web

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

// Exercise the embedded dashboard and real graph projection. Only the fixture
// database is visible to the web view. No daemon, provider or enrollment needed.
func runExplorerJourney(t *testing.T, command, script, success string) {
	t.Setenv("SAGE_UI_DIR", "")
	h, db := newSynapseTestHandler(t)
	for i, id := range []string{"Atlas", "Mira", "Aster", "Birch"} {
		require.NoError(t, h.BadgerStore.RegisterAgent(id, id, "member", "", "test", "", int64(i+1)))
	}
	record := insertLineageMemory(t, db, "one", "Atlas", "Original finding", "review", "")
	insertLineageMemory(t, db, "two", "Mira", "Second review", "review", "")
	seedCorroboration(t, db, "two", "Atlas", time.Now().UTC())
	insertTestTask(t, db, "handoff", "review", "codex")
	taskCtx := context.Background()
	require.NoError(t, db.LinkMemories(taskCtx, "one", "two", "supports"))
	for _, id := range []string{"Aster", "Birch"} {
		require.NoError(t, db.CreateAgent(taskCtx, &store.AgentEntry{AgentID: id, Name: id, Status: "active"}))
	}
	_, err := db.AssignTaskAndNotify(taskCtx, "handoff", "Aster")
	require.NoError(t, err)
	done, err := db.CompleteTaskAsAgent(taskCtx, "handoff", "Aster", memory.TaskStatusDone)
	require.NoError(t, err)
	require.True(t, done)
	require.NoError(t, db.UpdateTaskStatus(taskCtx, "handoff", memory.TaskStatusPlanned))
	_, err = db.AssignTaskAndNotify(taskCtx, "handoff", "Birch")
	require.NoError(t, err)
	stamp := time.Now().UTC()
	for i := 0; i <= 100; i++ {
		payload := "Project update"
		if i == 0 {
			payload = "Original evaluation"
		}
		require.NoError(t, db.InsertPipeline(taskCtx, &store.PipelineMessage{
			PipeID: fmt.Sprintf("fixture-%03d", i), FromAgent: "Aster", ToAgent: "Birch",
			Payload: payload, Status: "pending", CreatedAt: stamp, ExpiresAt: stamp.Add(time.Hour),
		}))
	}
	graph, err := h.computeGraphJSON(context.Background(), "committed", "", 250, true, nil)
	require.NoError(t, err)
	insertLineageMemory(t, db, "live", "Cedar", "Live review arrived", "review", "")
	updated, err := h.computeGraphJSON(context.Background(), "committed", "", 250, true, nil)
	require.NoError(t, err)
	// Insert after both graph snapshots: only a direct completion read can find it.
	const summary = "Historical completion metadata"
	hash := sha256.Sum256([]byte(summary))
	require.NoError(t, db.InsertMemory(taskCtx, &memory.MemoryRecord{
		MemoryID: "legacy-journal", SubmittingAgent: "sage-system", Content: summary, ContentHash: hash[:],
		MemoryType: memory.TypeObservation, DomainTag: "agent-pipeline", Provider: "sage-system",
		ConfidenceScore: 0.9, Status: memory.StatusCommitted, CreatedAt: stamp,
	}))
	require.NoError(t, db.ClaimPipeline(taskCtx, "fixture-000", "Birch"))
	require.NoError(t, db.CompletePipeline(taskCtx, "fixture-000", "Birch", "Reviewed", "legacy-journal"))
	publish := make(chan struct{})
	var published atomic.Bool
	ui := testRouter(h)
	var inspections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && !(r.Method == http.MethodPost && r.URL.Path == "/v1/dashboard/pipeline/send") {
			t.Errorf("unexpected %s %s during tour", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/ui/") {
			ui.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/dashboard/events":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, ": connected\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-publish:
				fmt.Fprint(w, "event: remember\ndata: {}\n\n")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			case <-r.Context().Done():
			}
		case "/fixture/publish":
			if published.CompareAndSwap(false, true) {
				close(publish)
			}
			w.WriteHeader(http.StatusNoContent)
		case "/v1/dashboard/pipeline":
			h.handlePipelineList(w, r)
		case "/v1/dashboard/network/synapses":
			h.handleSynapses(w, r)
		case "/v1/dashboard/memory/engrams":
			h.handleEngrams(w, r)
		case "/v1/dashboard/memory/graph":
			if published.Load() {
				_, _ = w.Write(updated)
				return
			}
			_, _ = w.Write(graph)
		case "/v1/dashboard/tasks/handoff/ownership", "/v1/dashboard/pipeline/fixture-000/completion",
			"/v1/dashboard/pipeline/recipients", "/v1/dashboard/pipeline/send", "/v1/dashboard/pipeline/stats":
			r.Host = "localhost:8080"
			r.Header.Set("Origin", "http://localhost:8080")
			r.Header.Set("Sec-Fetch-Site", "same-origin")
			ui.ServeHTTP(w, r)
		case "/v1/dashboard/memory/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"memories": []any{record}, "total": 1})
		case "/v1/dashboard/memory/one/lineage":
			if inspections.Add(1) > 1 {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(lineageView{
				ChainID: "fixture", Record: makeLineageRecord(record, "Atlas", true),
				Sources: []lineageRecord{}, Derivatives: []lineageRecord{},
				Signers: []string{"Fixture reviewer"}, ChildWindow: lineageChildWindow,
			})
		default:
			// Suppress first-run prompts and leave background panels empty.
			_, _ = w.Write([]byte(`{"authenticated":true,"auth_required":true,"completed":true,"done":true}`))
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, command, script, server.URL+"/ui/#/brain").CombinedOutput()
	t.Log(string(out))
	require.NoError(t, err)
	require.Contains(t, string(out), success)
	require.EqualValues(t, 2, inspections.Load())
}
