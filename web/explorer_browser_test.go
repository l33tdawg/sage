//go:build (darwin && webkit) || explorerchromium

package web

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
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
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/stretchr/testify/require"
)

// Exercise the embedded dashboard and real graph projection. Only the fixture
// database is visible to the web view. No daemon, provider or enrollment needed.
func runExplorerJourney(t *testing.T, command, script, success string) {
	t.Helper()
	runExplorerCommand(t, success, command, script)
}

func runExplorerCommand(t *testing.T, success, command string, args ...string) {
	t.Setenv("SAGE_UI_DIR", "")
	h, db := newSynapseTestHandler(t)
	for i, id := range []string{"Atlas", "Mira", "Aster", "Birch"} {
		require.NoError(t, h.BadgerStore.RegisterAgent(id, id, "member", "", "test", "", int64(i+1)))
	}
	record := insertLineageMemoryAt(t, db, "one", "Atlas", "Original finding · see fixture-review-100", "review", "", time.Now().UTC().Add(-time.Minute))
	second := insertLineageMemory(t, db, "two", "Mira", "Second review", "review", "")
	seedCorroboration(t, db, "two", "Atlas", time.Now().UTC())
	insertTestTask(t, db, "handoff", "review", "codex")
	taskCtx := context.Background()
	execution := int64(374)
	require.NoError(t, db.InsertGovProposal(taskCtx, &store.GovProposal{
		ProposalID: "0123456789abcdef0123456789abcdef", Operation: "update_power",
		Status: "executed", CreatedHeight: 340, ExpiryHeight: 450, ExecutedHeight: &execution,
		Reason: "private proposal reason", ProposerID: "private proposer", TargetAgentID: "private target",
	}))
	require.NoError(t, db.PublishLegacyMemoryAdoptionProgress(taskCtx, store.LegacyMemoryAdoptionProgress{
		State: "migrating", Discovered: 83, Converted: 78, Remaining: 4, Recovery: 1, Revision: 11,
	}))
	require.NoError(t, db.LinkMemories(taskCtx, "one", "two", "supports"))
	for _, id := range []string{"Aster", "Birch"} {
		require.NoError(t, db.CreateAgent(taskCtx, &store.AgentEntry{AgentID: id, Name: id, Status: "active"}))
	}
	require.NoError(t, db.CreateAgent(taskCtx, &store.AgentEntry{AgentID: "Mira", Name: "Research reviewer", Status: "active"}))
	// Put older assignments and notices beyond both independent page limits.
	for i := 0; i < 100; i++ {
		_, err := db.AssignTaskAndNotify(taskCtx, "handoff", []string{"Aster", "Birch"}[i%2])
		require.NoError(t, err)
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
		id := fmt.Sprintf("fixture-%03d", i)
		if i == 100 {
			id = "fixture-review-100"
		}
		require.NoError(t, db.InsertPipeline(taskCtx, &store.PipelineMessage{
			PipeID: id, FromAgent: "Aster", ToAgent: "Birch",
			Payload: payload, Status: "pending", CreatedAt: stamp, ExpiresAt: stamp.Add(time.Hour),
		}))
	}
	// These sort between fixture-review-100 and fixture-099. Neither
	// Aster's task search nor the Aster/Birch conversation should page
	// through this unrelated traffic.
	for i := 0; i < 101; i++ {
		require.NoError(t, db.InsertPipeline(taskCtx, &store.PipelineMessage{
			PipeID: fmt.Sprintf("fixture-other-%03d", i), FromAgent: "Mira", ToAgent: "Atlas",
			Payload: "Unrelated project", Status: "pending", CreatedAt: stamp, ExpiresAt: stamp.Add(time.Hour),
		}))
	}
	require.NoError(t, db.InsertPipeline(taskCtx, &store.PipelineMessage{
		PipeID: "board-inbound", FromAgent: "Birch", ToAgent: "Birch",
		SourceChainID: "south", SourcePipeID: "original",
		Payload: "Southern report", Status: "pending", CreatedAt: stamp, ExpiresAt: stamp.Add(time.Hour),
	}))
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
	// Project a signed task into this fixture only. The frozen map does not
	// include it, so opening the new card requires the returned memory ID.
	insertTestTask(t, db, "second-card", "work", "codex")
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	h.SigningKey = key
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			fmt.Fprint(w, `{"result":{"node_info":{"network":"tour-chain","moniker":"Test node"},"sync_info":{"latest_block_height":"375","latest_block_time":"2025-12-01T00:00:00Z","latest_app_hash":"ffaf103124bc","catching_up":false}}}`)
			return
		case "/net_info":
			fmt.Fprint(w, `{"result":{"n_peers":"0"}}`)
			return
		case "/abci_info":
			fmt.Fprint(w, `{"result":{"response":{"app_version":"26"}}}`)
			return
		case "/num_unconfirmed_txs":
			fmt.Fprint(w, `{"result":{"n_txs":"0"}}`)
			return
		case "/validators":
			if r.URL.Query().Get("height") == "375" {
				fmt.Fprint(w, `{"result":{"block_height":"375","total":"1","validators":[{"pub_key":{"value":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="},"voting_power":"12"}]}}`)
				return
			}
			fmt.Fprint(w, `{"result":{"block_height":"376","total":"1","validators":[{"pub_key":{"value":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="},"voting_power":"21"}]}}`)
			return
		}
		raw, err := hex.DecodeString(strings.TrimPrefix(r.URL.Query().Get("tx"), "0x"))
		require.NoError(t, err)
		parsed, err := tx.DecodeTx(raw)
		require.NoError(t, err)
		m := parsed.MemorySubmit
		require.NotNil(t, m)
		if r.URL.Path == "/broadcast_tx_sync" {
			require.Equal(t, tx.MemoryTypeObservation, m.MemoryType)
			require.Equal(t, "Restored sample", m.Content)
			fmt.Fprintf(w, `{"result":{"code":0,"hash":"%s"}}`, requestBoundHash(r))
			return
		}
		require.Equal(t, tx.MemoryTypeTask, m.MemoryType)
		require.Contains(t, []string{"[TASK] Review fixture", "[TASK] Revised second card"}, m.Content)
		require.NoError(t, db.InsertMemory(taskCtx, &memory.MemoryRecord{
			MemoryID: m.MemoryID, SubmittingAgent: hex.EncodeToString(parsed.AgentPubKey),
			MemoryType: memory.TypeTask, TaskStatus: memory.TaskStatusPlanned, DomainTag: m.DomainTag,
			Content: m.Content, ContentHash: m.ContentHash, ConfidenceScore: m.ConfidenceScore,
			Status: memory.StatusCommitted, CreatedAt: time.Now().UTC(),
		}))
		writeCommitOKAt(w, r, 4, "")
	}))
	defer rpc.Close()
	h.CometBFTRPC = rpc.URL
	publish := make(chan struct{})
	var published, contactWithdrawn atomic.Bool
	// Pin the exact sent-history request across retention. Never print the
	// cursor or message data, even when a native run fails.
	var sentPage atomic.Pointer[string]
	var swept atomic.Bool
	var afterSweep atomic.Int32
	// Exercise off-map citations with app-v30 active on the two real routes.
	cf := newAppV23DashboardRouteFixture(t)
	cf.handler.LineageChainID = "fixture"
	cf.handler.AppV30ActiveFn = func() bool { return true }
	original, err := db.GetPipeline(taskCtx, "fixture-000")
	require.NoError(t, err)
	// Use the same message database for both views; publish both the inspected
	// record and the cited memory for canonical policy checks.
	cf.handler.store = db
	publishAppV23DashboardRecord(t, db, cf.badger, record.MemoryID, uint8(store.ClearanceInternal), true)
	cited := insertLineageMemory(t, db, "off-map-filing", "Aster", "Accepted the historical review", "review", "")
	publishAppV23DashboardRecord(t, db, cf.badger, cited.MemoryID, uint8(store.ClearancePublic), true)
	token, err := db.StageMessageCitation(taskCtx, "Aster", original.PipeID, "reply", cf.handler.pipelineVisibility())
	require.NoError(t, err)
	require.NoError(t, db.ClaimMessageCitation(taskCtx, token, "Aster", cited.MemoryID, cited.ContentHash, cf.handler.pipelineVisibility()))
	dispute := insertLineageMemory(t, db, "disputed", "Aster", "Original estimate under review", "review", "")
	require.NoError(t, db.MarkDisputed(taskCtx, dispute.MemoryID, 312, 2, stamp))
	publishAppV23DashboardRecord(t, db, cf.badger, dispute.MemoryID, uint8(store.ClearancePublic), true)
	// No ID in either text: the search must use the actual filing citation.
	token, err = db.StageMessageCitation(taskCtx, "Aster", "fixture-review-100", "request", cf.handler.pipelineVisibility())
	require.NoError(t, err)
	require.NoError(t, db.ClaimMessageCitation(taskCtx, token, "Aster", dispute.MemoryID, dispute.ContentHash, cf.handler.pipelineVisibility()))
	publishAppV23DashboardRecord(t, db, cf.badger, second.MemoryID, uint8(store.ClearancePublic), true)
	token, err = db.StageMessageCitation(taskCtx, "Mira", "fixture-other-100", "request", cf.handler.pipelineVisibility())
	require.NoError(t, err)
	require.NoError(t, db.ClaimMessageCitation(taskCtx, token, "Mira", second.MemoryID, second.ContentHash, cf.handler.pipelineVisibility()))
	citations := testRouter(cf.handler)
	ui := testRouter(h)
	var inspections atomic.Int32
	var denySource atomic.Bool
	var startupChecks atomic.Int32
	// This result is visible in the search snapshot but temporarily absent
	// from the local store. Restore it only after the first real bulk edit.
	late := *record
	late.MemoryID, late.Content = "late", "Original follow-up"
	lateHash := sha256.Sum256([]byte(late.Content))
	late.ContentHash = lateHash[:]
	copied := *record
	copied.MemoryID, copied.Content, copied.DomainTag = "south-copy", "Budget from South", "finance"
	copyHash := sha256.Sum256([]byte(copied.Content))
	copied.ContentHash = copyHash[:]
	sourceCopy := makeLineageRecord(&copied, "Atlas", true)
	var tagWrites atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upload := r.Method == http.MethodPost && (r.URL.Path == "/v1/dashboard/import/preview" || r.URL.Path == "/v1/dashboard/import/confirm")
		order := r.Method == http.MethodPut && r.URL.Path == "/v1/dashboard/tasks/order"
		drop := r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/dashboard/tasks/") && strings.HasSuffix(r.URL.Path, "/drop")
		edit := r.Method == http.MethodPut && r.URL.Path == "/v1/dashboard/tasks/second-card/replace"
		handoff := r.Method == http.MethodPut && (r.URL.Path == "/v1/dashboard/tasks/handoff/handoff" || r.URL.Path == "/v1/dashboard/tasks/handoff/transition")
		readPreview := r.Method == http.MethodPost && r.URL.Path == "/v1/dashboard/memory/one/read-preview"
		if r.Method == http.MethodPost && r.URL.Path == "/fixture/deny-source" {
			denySource.Store(true)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/dashboard/memory/bulk" {
			r.Host = "localhost:8080"
			r.Header.Set("Origin", "http://localhost:8080")
			r.Header.Set("Sec-Fetch-Site", "same-origin")
			result := httptest.NewRecorder()
			ui.ServeHTTP(result, r)
			if tagWrites.Add(1) == 1 {
				if err := db.InsertMemory(taskCtx, &late); err != nil {
					t.Errorf("restore late memory: %v", err)
				}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(result.Code)
			_, _ = w.Write(result.Body.Bytes())
			return
		}
		if r.Method == http.MethodPut && r.URL.Path == "/v1/dashboard/federation/connections/south/agent-exposure" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"error":"Visibility changed. Refresh to check the saved rule."}`)
			return
		}
		if !readPreview && r.Method != http.MethodGet && !upload && !handoff && !order && !drop && !edit && !(r.Method == http.MethodPost && (r.URL.Path == "/fixture/purge-completed" || r.URL.Path == "/v1/dashboard/tasks/handoff/handoff-preview" || r.URL.Path == "/v1/dashboard/pipeline/send" || r.URL.Path == "/v1/dashboard/tasks")) {
			t.Errorf("unexpected %s %s during tour", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/ui/") {
			ui.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if readPreview || r.URL.Path == "/v1/dashboard/network/access" {
			r.Host = "localhost:8080"
			r.Header.Set("Origin", "http://localhost:8080")
			r.Header.Set("Sec-Fetch-Site", "same-origin")
			citations.ServeHTTP(w, r)
			return
		}
		if upload || strings.HasPrefix(r.URL.Path, "/v1/dashboard/governance/proposals/") || r.URL.Path == "/v1/dashboard/tasks" || strings.HasPrefix(r.URL.Path, "/v1/dashboard/tasks/") {
			r.Host = "localhost:8080"
			r.Header.Set("Origin", "http://localhost:8080")
			r.Header.Set("Sec-Fetch-Site", "same-origin")
			ui.ServeHTTP(w, r)
			return
		}
		switch r.URL.Path {
		case "/v1/dashboard/auth/check":
			// Simulate a node restarting just as the saved Explorer page reopens.
			if startupChecks.Add(1) == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]bool{"auth_required": true, "authenticated": true})
		case "/v1/dashboard/federation/activity":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "event: federation_activity\ndata: "+`{"items":[{"id":"attempt","chain_id":"south","direction":"outbound","kind":"send","state":"failed","at":"%s"},{"id":"board-inbound","chain_id":"south","source":"Birch","target":"Birch","direction":"inbound","kind":"send","state":"received","at":"%s"}]}`+"\n\n", time.Now().UTC().Format(time.RFC3339), time.Now().UTC().Format(time.RFC3339))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "/v1/dashboard/events":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, ": connected\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-publish:
				fmt.Fprint(w, `event: pipeline_send
data: {"type":"pipeline_send"}

event: recall
data: {"type":"recall","content":"2 memories"}

event: search
data: {"type":"search","content":"1 memories"}

event: hybrid
data: {"type":"hybrid","content":"3 memories"}

event: governance
data: {"type":"governance","data":{"action":"propose","proposal_id":"0123456789abcdef0123456789abcdef"}}

event: block
data: {"type":"block","data":{"height":"42","transactions":2}}

event: block
data: {"type":"block","data":{"height":"374","transactions":0,"validator_update":true,"block_time":"2025-11-30T23:59:59Z","block_hash":"ABABABABABABABABABABABABABABABABABABABABABABABABABABABABABABABAB"}}

event: task
data: {"type":"task","memory_id":"handoff"}

event: remember
data: {"type":"remember","memory_id":"off-map-filing","content":"unverified text"}

event: remember
data: {"type":"remember","memory_id":"live","content":"unverified text"}

`)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			case <-r.Context().Done():
			}
		case "/fixture/purge-completed":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			// Advance the retention cutoff only in this test's temporary database.
			purged, err := db.PurgePipelines(r.Context(), time.Now().Add(time.Hour))
			if err != nil || purged != 1 {
				t.Errorf("purge completed fixture: count=%d err=%v", purged, err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			swept.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "/fixture/contact":
			require.NoError(t, db.UpdateAgentLastSeen(taskCtx, "Aster", time.Now()))
			w.WriteHeader(http.StatusNoContent)
		case "/fixture/withdraw-contact":
			contactWithdrawn.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "/fixture/publish":
			if published.CompareAndSwap(false, true) {
				close(publish)
			}
			w.WriteHeader(http.StatusNoContent)
		case "/v1/dashboard/pipeline/fixture-000/citations", "/v1/dashboard/memory/off-map-filing/lineage", "/v1/dashboard/memory/disputed/lineage", "/v1/dashboard/memory/two/lineage":
			signAgentGET(t, r, cf.keys["current-root"])
			citations.ServeHTTP(w, r)
		case "/v1/dashboard/pipeline":
			q := r.URL.Query()
			if q.Get("agent_id") == "Aster" && q.Get("direction") == "sent" {
				request := q.Encode()
				if !swept.Load() {
					if q.Get("cursor") != "" {
						sentPage.Store(&request)
					}
				} else {
					before := sentPage.Load()
					if before == nil || *before != request {
						t.Error("sent history changed page or scope after retention")
					}
					rec := httptest.NewRecorder()
					h.handlePipelineList(rec, r)
					var page struct {
						Items []json.RawMessage `json:"items"`
					}
					err := json.Unmarshal(rec.Body.Bytes(), &page)
					t.Logf("sent history after retention: request=%d status=%d rows=%d", afterSweep.Add(1), rec.Code, len(page.Items))
					if err != nil || rec.Code != 200 || page.Items == nil || len(page.Items) != 0 {
						t.Error("expected an empty, verified sent page after retention")
					}
					for k, values := range rec.Header() {
						w.Header()[k] = values
					}
					w.WriteHeader(rec.Code)
					_, _ = w.Write(rec.Body.Bytes())
					return
				}
			}
			h.handlePipelineList(w, r)
		case "/v1/dashboard/network/synapses":
			h.handleSynapses(w, r)
		case "/v1/dashboard/memory/engrams":
			h.handleEngrams(w, r)
		case "/v1/dashboard/memory/graph":
			if r.URL.Query().Get("domain") != "" {
				h.handleGraph(w, r)
				return
			}
			if published.Load() {
				_, _ = w.Write(updated)
				return
			}
			_, _ = w.Write(graph)
		case "/v1/dashboard/federation/connections":
			_, _ = w.Write([]byte(`{"connections":[{"remote_chain_id":"south","peer_name":"South","status":"active","peer_agent_id":"operator","local_role":"host","expired":false,"sharing_paused":false}],"local_chain_id":"fixture"}`))
		case "/v1/dashboard/federation/shareable-domains":
			_, _ = w.Write([]byte(`{"domains":[{"domain":"review"}]}`))
		case "/v1/dashboard/federation/connections/south/sync":
			_, _ = w.Write([]byte(`{"remote_chain_id":"south","subscription_version":"initial","remote_publish_domains":[],"subscribe_domains":[]}`))
		case "/v1/dashboard/federation/connections/south/pipe-contacts":
			if contactWithdrawn.Load() {
				_, _ = w.Write([]byte(`{"remote_chain_id":"south","remote_known":true,"local_node_contacts":{"contacts":[{"agent_id":"Birch","display_name":"Birch","available":true,"accepting":true,"authorization_mode":"node-messaging-v1"}]},"remote_contacts":{"contacts":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"remote_chain_id":"south","remote_known":true,"local_node_contacts":{"contacts":[{"agent_id":"Birch","display_name":"Birch","available":true,"accepting":true,"authorization_mode":"node-messaging-v1"}]},"remote_contacts":{"contacts":[{"agent_id":"Birch","display_name":"Birch","available":true,"accepting":true,"authorization_mode":"node-messaging-v1"}]}}`))
		case "/v1/dashboard/federation/connections/south/status":
			_, _ = w.Write([]byte(`{"reachable":true,"capabilities":["federated-node-messaging-v1"]}`))
		case "/v1/dashboard/federation/connections/south/permissions":
			if r.Header.Get("X-SAGE-Local-Topic") == "review" && r.URL.Query().Get("live") == "0" {
				scope := ""
				if r.Header.Get("X-SAGE-Review-Owner") == cf.ids["manager"] {
					scope = `"owned_topics":["review","research"],"exclusions":["research.private"],`
				}
				_, _ = fmt.Fprintf(w, `{"remote_chain_id":"south","sharing_version":"first","local_legacy":false,"local_paused":false,"copy_alignment_pending":false,"local_permissions":[{"domain":"review","read":true,"write":false,"copy":false}],"local_agent_review":{%s"topic":"review","operator":"operator","rule":{"owner_agent_id":"%s","owner_name":"Research desk","max_classification":2,"revision":1}}}`, scope, cf.ids["manager"])
				return
			}
			_, _ = w.Write([]byte(`{"remote_chain_id":"south","local_legacy":false,"local_paused":false,"copy_alignment_pending":false,"local_permissions":[{"domain":"review","read":true,"write":false,"copy":false}],"remote_known":true,"remote_permissions":[{"domain":"finance","read":true}]}`))
		case "/v1/dashboard/federation/connections/south/agent-exposure":
			_, _ = fmt.Fprintf(w, `{"remote_chain_id":"south","exposure":{"remote_chain_id":"south","peer_agent_id":"operator","policy_epoch":"first","remote_ca_pin":"fixture","mode":"none","revision":1},"agents":[{"agent_id":"%s","display_name":"Research desk"}]}`, cf.ids["manager"])
		case "/v1/dashboard/federation/connections/south/reader-restrictions":
			_, _ = fmt.Fprintf(w, `{"remote_chain_id":"south","restrictions":[{"remote_chain_id":"south","peer_agent_id":"operator","policy_epoch":"first","remote_ca_pin":"fixture","local_agent_id":"%s","state":"active","revision":1,"deny_all":false,"denied_domains":["finance.payroll"]}]}`, cf.ids["manager"])
		case "/v1/dashboard/settings/federation":
			_, _ = w.Write([]byte(`{"enabled":true,"configurable":true}`))
		case "/v1/dashboard/federation/readiness":
			_, _ = w.Write([]byte(`{"ready":true}`))
		case "/v1/dashboard/federation/lan-endpoint":
			_, _ = w.Write([]byte(`{"suggested_endpoint":"https://north.example:9443"}`))
		case "/v1/dashboard/federation/join/routes":
			_, _ = w.Write([]byte(`{"state":"ready","candidates":[{"kind":"direct","ready":true}]}`))
		case "/v1/dashboard/memory/adoption-progress", "/v1/dashboard/health", "/v1/dashboard/chain/validators", "/v1/dashboard/network/agents", "/v1/dashboard/network/activity", "/v1/dashboard/stats",
			"/v1/dashboard/pipeline/fixture-000/completion",
			"/v1/dashboard/pipeline/recipients", "/v1/dashboard/pipeline/send", "/v1/dashboard/pipeline/stats":
			r.Host = "localhost:8080"
			r.Header.Set("Origin", "http://localhost:8080")
			r.Header.Set("Sec-Fetch-Site", "same-origin")
			ui.ServeHTTP(w, r)
		case "/v1/dashboard/memory/list":
			if r.URL.Query().Get("status") == "challenged" {
				signAgentGET(t, r, cf.keys["current-root"])
				citations.ServeHTTP(w, r)
				return
			}
			rows := []*memory.MemoryRecord{record, &late}
			if tagWrites.Load() > 0 {
				rows[0], rows[1] = rows[1], rows[0]
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"memories": rows, "total": len(rows)})
		case "/v1/dashboard/memory/south-copy/lineage":
			_ = json.NewEncoder(w).Encode(lineageView{
				ChainID: "fixture", Record: sourceCopy, CopyOrigin: &lineageOrigin{Chain: "south", ID: "original-budget"},
				Sources: []lineageRecord{}, Derivatives: []lineageRecord{}, Signers: []string{},
			})
		case "/v1/dashboard/memory/handoff/lineage":
			task, err := db.GetMemory(r.Context(), "handoff")
			if err != nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(lineageView{
				ChainID: "fixture", Record: makeLineageRecord(task, task.SubmittingAgent, true), LocalTask: true,
				Sources: []lineageRecord{sourceCopy}, Derivatives: []lineageRecord{}, Signers: []string{},
			})
		case "/v1/dashboard/memory/one/lineage":
			inspection := inspections.Add(1)
			if denySource.Load() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			// The citation disappears before reveal, but the source remains visible.
			var citation *store.MessageCitation
			if inspection == 1 {
				citation = &store.MessageCitation{MessageID: "fixture-citation", Part: "request", From: "Fixture sender", To: "Atlas", SentAt: record.CreatedAt}
			}
			_ = json.NewEncoder(w).Encode(lineageView{
				MessageCitation: citation,
				ChainID:         "fixture", Record: makeLineageRecord(record, "Atlas", true),
				Sources: []lineageRecord{}, Derivatives: []lineageRecord{},
				Signers: []string{"Fixture reviewer"}, ChildWindow: lineageChildWindow,
			})
		default:
			// Suppress first-run prompts and leave background panels empty.
			_, _ = w.Write([]byte(`{"authenticated":true,"auth_required":true,"completed":true,"done":true}`))
		}
	}))
	defer server.Close()
	// TestExplorerMacWebKit precompiles its Swift helper, and TestExplorerMacTauri
	// may still need to build its example. Keep a bounded run window that gives
	// the helper's own 90-second watchdog room to report a UI timeout cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, command, append(args, server.URL+"/ui/#/brain")...).CombinedOutput()
	t.Log(string(out))
	require.NoError(t, err, "explorer command failed (context %v):\n%s", ctx.Err(), string(out))
	require.Contains(t, string(out), success)
	require.GreaterOrEqual(t, afterSweep.Load(), int32(2), "expected a recheck and a retry after retention")
	// Each additional editor round trip checks the record before and after.
	require.EqualValues(t, 10, inspections.Load())
	require.EqualValues(t, 2, tagWrites.Load())
	for _, id := range []string{"one", "late"} {
		tags, err := db.GetTags(taskCtx, id)
		require.NoError(t, err)
		require.Equal(t, []string{"reviewed"}, tags)
	}
}
